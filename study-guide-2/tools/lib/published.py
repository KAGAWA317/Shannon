"""从成品反查内容源和工作树，不调用 HTML 渲染函数。"""
import hashlib
import json
import posixpath
import re
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import unquote, urlsplit

from .errors import GuideError
from .source import SourceFile, resolve_rel
from .targets import verify_targets


def audit(root, target, parsed, errors):
    base = Path(resolve_rel(root, target))
    def load(name):
        return json.loads(Path(resolve_rel(str(base), name)).read_text(encoding='utf-8-sig'))
    def fail(page, code, message, step=None, **details):
        errors.append(dict(page=page, code=code, message=message, step=step, **details))

    home = target + '/index.html'
    try:
        pages = [load('content/pages/' + f.name) for f in sorted((base/'content/pages').glob('*.json'))]
        ts, ns = load('content/targets.json'), load('content/notes.json')
        saved = load('_work/targets-report.json')
        if isinstance(ts, dict): ts = ts['targets']
        if isinstance(ns, dict): ns = ns['notes']
        if not pages or not ts or not ns:
            fail(home, 'EMPTY_MANIFEST', '缺少页面、代码目标或批注清单')
            return [], 0
        live = verify_targets(root, ts, ns, strict=True)
    except (GuideError, OSError, ValueError, KeyError, TypeError) as exc:
        fail(home, 'BAD_INPUT', str(exc))
        return [], 0
    expected = {p['path']:p for p in pages}
    if len(expected) != len(pages) or len({x['id'] for x in pages}) != len(pages):
        fail(home, 'DUP_PAGE', '重复路径或页面 ID')
    for page in sorted(set(expected) ^ set(parsed)):
        fail(page, 'PAGE_SET', '内容清单和实际文件不符')
    if not live['ok'] or live['summary']['untested'] or not saved.get('ok'):
        fail(home, 'INVALID_REPORT', '未通过全量严格定位', summary=live['summary'])
    data = json.dumps([ts, ns], ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    if saved.get('manifest_sha256') != hashlib.sha256(data.encode()).hexdigest():
        fail(home, 'STALE_REPORT', '清单与落盘报告不一致')
    by_kind, changed = {}, set()
    for group, key in [('results', 'target_id'), ('notes', 'note_id')]:
        rows = live[group]
        old = saved.get(group, [])
        if len(rows) != len(old):
            fail(home, 'INVALID_REPORT', '定位条目数不匹配', group=group)
        by_kind[group] = {}
        for i, row in enumerate(rows):
            if row.get('ok') and not row.get('skipped'):
                ident = row[key]
                if ident in by_kind[group] and (group == 'results' or row != by_kind[group][ident]):
                    fail(home, 'DUP_TARGET', '重复 ID 或一条批注对应多处', target=ident)
                by_kind[group][ident] = row
            if i >= len(old) or row != old[i]:
                changed.add((group, row.get(key) or (old[i].get(key) if i < len(old) else None)))
    if changed:
        fail(home, 'SOURCE_CHANGED', '源码、定位结果或报告已变化', affected=len(changed))
    ids = {page:Counter(el['attrs']['id'] for el in col.elements if 'id' in el['attrs'])
           for page,col in parsed.items()}
    for page, col in parsed.items():
        for name,count in ids[page].items():
            if not name or count != 1:
                fail(page, 'DUPLICATE_ID', '页面 ID 为空或重复', name, count=count)
        if not any(el['tag']=='html' and 'data-repo-root' in el['attrs'] for el in col.elements):
            fail(page,'NO_DATA_ROOT','页面没有声明仓库根')
        for tag,attr,url,line in col.links:
            if attr != 'href' or not url or url == '#': continue
            dest = urlsplit(url)
            if dest.scheme or dest.netloc or not dest.fragment: continue
            dest_page = posixpath.normpath(posixpath.join(posixpath.dirname(page), unquote(dest.path))) if dest.path else page
            if ids.get(dest_page,{}).get(unquote(dest.fragment)) != 1:
                fail(page,'BROKEN_FRAGMENT','目标片段不存在或不唯一', url=url, line=line)

    pairs = {(m.get('note_id'), m.get('target_id')) for m in ns}
    declared = {x.get('target_id'):x.get('note_id') for x in ts}
    for n,c in pairs:
        if c not in declared or (declared.get(c) and n != declared[c]):
            fail(home, 'PAIR_CONFLICT', '批注表与代码目标声明不一致', note=n, target=c)
    if len(pairs) != len(ns):
        fail(home,'DUP_PAIR','批注映射重复')
    for c,n in declared.items():
        if n and (n,c) not in pairs:
            fail(home,'UNREGISTERED_PAIR','目标声明了未经登记的批注配对',note=n,target=c)
    entries, sources, total = [], {}, 0
    for page, obj in expected.items():
        steps = [b for b in obj['blocks'] if b['type']=='step']
        total += len(steps)
        if page not in parsed: continue
        col = parsed[page]
        groups = defaultdict(list)
        actual = []
        for el in col.elements:
            a = el['attrs']
            classes = a.get('class','').split()
            if el['tag']=='section' and 'step' in classes:
                actual.append(a.get('id'))
            if any(x in a for x in ('data-line','data-target','data-path','data-kind','data-copy')) or 'loc' in classes:
                groups[el['step']].append(el)
        want = [s.get('id') for s in steps]
        if want != actual or len(want) != len(set(want)) or not all(want):
            fail(page,'STEP_SET','步骤缺失、多出、重复或顺序不同',expected=want,actual=actual)
        for sid in set(groups)-set(want):
            fail(page,'ORPHAN_ENTRY','有不属于已登记步骤的入口',sid)
        for step in steps:
            sid, n, c = step['id'], step.get('note_target'), step.get('code_target')
            group = groups[sid]
            if len(group)!=4:
                fail(page,'ENTRY_MISMATCH','每步应有两个按钮和两段可复制的定位文字',sid,actual=len(group))
                continue
            if (n,c) not in pairs:
                fail(page,'STEP_PAIR','页面这对入口未登记',sid,note=n,target=c)
            locations = []
            for i,(kind,ident,label,cls) in enumerate([('notes',n,'阅读源码批注','btn-note'),('results',c,'直达关键代码','btn-code')]):
                row = by_kind[kind].get(ident)
                if (kind, ident) in changed:
                    fail(page,'SOURCE_CHANGED','当前源码或解析结果与构建报告不符',sid,target=ident)
                if row is None:
                    fail(page,'BAD_TARGET','目标无法唯一解析',sid,target=ident)
                    continue
                path, ln = row['path'], row['line']
                locations.append((path, ln))
                btn, loc = group[2*i:2*i+2]
                attrs = btn['attrs']
                locstr = '%s:%d'%(path,ln)
                k = 'note' if not i else row['kind']
                if (btn['tag']!='a' or cls not in attrs.get('class','').split() or ''.join(btn['text']).strip()!=label
                    or attrs.get('href')!='#' or attrs.get('data-col','1')!='1'
                    or [attrs.get('data-'+t) for t in ('target','path','line','kind')] != [ident,path,str(ln),k]):
                    fail(page,'ENTRY_MISMATCH','按钮类型、顺序、目标或落点错误',sid,target=ident,expected=locstr)
                if (loc['tag']!='code' or 'loc' not in loc['attrs'].get('class','').split()
                    or loc['attrs'].get('data-copy') != locstr or ''.join(loc['text']) != locstr):
                    fail(page,'LOCATION_MISMATCH','显示或复制的位置不一致',sid,expected=locstr)
                if path not in sources: sources[path]=SourceFile(root,path)
                src=sources[path]
                text=src.line_text(ln)
                if (not text.strip() or text != row.get('line_text' if i else 'text') or src.sha256!=row['file_sha256']
                    or (i==0 and not re.match(r'^\s*(?://|#) \[SG2:'+re.escape(ident)+r'\] \S',text))
                    or (i==1 and text.lstrip().startswith(('//','# ','/*')))):
                    fail(page,'SOURCE_MISMATCH','实际源码行与目标不一致',sid,target=ident,path=path,line=ln)
                entries.append(dict(page=page,step=sid,kind=k,target=ident,path=path,line=ln,scope=row.get('scope'),
                                    file_sha256=src.sha256,line_sha256=hashlib.sha256(text.encode()).hexdigest()))
            if len(locations)==2 and (locations[0]==locations[1] or locations[0][0]!=locations[1][0]):
                fail(page,'PAIR_LOCATION','批注和关键决定必须在同文件的不同位置',sid,locations=locations)
    if not total or len(entries)!=2*total:
        fail(home,'INCOMPLETE_SITE','步骤集合为空或入口数不足',steps=total,entries=len(entries))
    return entries,total
