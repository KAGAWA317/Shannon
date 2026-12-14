"""片段匹配：空白归一化 + 偏移回溯 + 词边界 + 注释/字符串排除。

规则（brief 第 8 节）：
- 只做空白归一化，大小写与标点必须完全一致。
- 匹配必须落在指定作用域内的一条语句上。
- 落在注释或字符串字面量里的匹配不算数——否则「语句只存在于注释里」会被误判成命中。

两种空白模式：
- strict：连续空白折叠成一个空格（brief 的字面要求）。原样复制的片段走这条。
- loose ：再进一步删掉全部空白。用于「片段是跨行代码、作者把它连成一行写」的情况，
  否则 `query_agent(&self` 永远匹配不上源码里的 `query_agent(  &self`。
  loose 命中会在结果里标 match_mode=loose，不静默。
"""

import bisect
import re

from .errors import GuideError

_WS = re.compile(r"\s+")


def _is_word(ch):
    """词字符判定：ASCII 标识符字符 + 任何 Unicode 字母数字。

    不能用 `[0-9A-Za-z_$\\u0080-\\uffff]`：中文标点（：、「」）也落在那个区间里，
    会让「片段结尾正好是中文冒号」被误判成词边界失败。
    """
    return ch.isalnum() or ch in "_$"


def normalize_with_map(text, drop_all=False):
    """归一化 text，并返回 (归一化文本, 索引映射)。

    map[i] 是归一化文本第 i 个字符在原文中的字符偏移。
    drop_all=False 时连续空白折叠成一个空格；True 时直接删掉所有空白。
    """
    out = []
    mp = []
    prev_space = False
    for i, ch in enumerate(text):
        if ch.isspace():
            if drop_all:
                continue
            if prev_space:
                continue
            out.append(" ")
            mp.append(i)
            prev_space = True
        else:
            out.append(ch)
            mp.append(i)
            prev_space = False
    return "".join(out), mp


def normalize_snippet(snippet, drop_all=False):
    """归一化 target 里的片段；首尾空白去掉（缩进不属于语义）。"""
    if snippet is None:
        raise GuideError("BAD_TARGET", "target 缺少 snippet")
    s = _WS.sub("", snippet) if drop_all else _WS.sub(" ", snippet).strip()
    if not s.strip():
        raise GuideError("BAD_TARGET", "snippet 归一化后为空")
    return s


def _boundary_ok(hay, idx, needle):
    """词边界检查：`len(x)` 不应匹配到 `alen(x)`，`> 0` 不应匹配到 `>= 0`。

    只在片段首/尾是词字符时检查；标点开头（`if`、`}`、`.Get`）不做额外限制。
    """
    if needle and _is_word(needle[0]) and idx > 0 and _is_word(hay[idx - 1]):
        return False
    end = idx + len(needle)
    if needle and _is_word(needle[-1]) and end < len(hay) and _is_word(hay[end]):
        return False
    return True


class Matcher:
    """针对一段文本预计算归一化结果，可反复搜索不同片段。"""

    def __init__(self, text):
        self.text = text
        self._strict = normalize_with_map(text, drop_all=False)
        self._loose = None

    def _find_in(self, form, snippet_norm, loose=False):
        norm, mp = form
        hits = []
        start = 0
        while True:
            idx = norm.find(snippet_norm, start)
            if idx < 0:
                break
            s = mp[idx]
            e = mp[idx + len(snippet_norm) - 1] + 1
            if loose:
                # loose 模式把空白全删了，归一化串里前后两个标识符会粘在一起，
                # 因此词边界要回原文判断，不能拿归一化串比。
                ok = True
                if snippet_norm and _is_word(snippet_norm[0]) and s > 0 \
                        and _is_word(self.text[s - 1]):
                    ok = False
                if ok and snippet_norm and _is_word(snippet_norm[-1]) \
                        and e < len(self.text) and _is_word(self.text[e]):
                    ok = False
                if ok:
                    hits.append((s, e))
            elif _boundary_ok(norm, idx, snippet_norm):
                hits.append((s, e))
            start = idx + 1
        return hits

    def find(self, snippet):
        """返回 (hits, mode)；mode 为 strict 或 loose。

        hits 是 [(start, end)]，原文字符偏移。
        """
        strict_snip = normalize_snippet(snippet, drop_all=False)
        hits = self._find_in(self._strict, strict_snip)
        if hits:
            return hits, "strict"
        if self._loose is None:
            self._loose = normalize_with_map(text=self.text, drop_all=True)
        loose_snip = normalize_snippet(snippet, drop_all=True)
        hits = self._find_in(self._loose, loose_snip, loose=True)
        return hits, ("loose" if hits else "strict")


class RangeSet:
    """一组 [start, end) 区间，用于判断某个偏移是否落在注释/字符串内部。"""

    def __init__(self, ranges):
        self.ranges = sorted((s, e) for s, e in ranges if e > s)
        self.starts = [s for s, _ in self.ranges]

    def contains(self, off, strict=False):
        """off 是否落在区间内。

        strict=False（注释）：包含区间起点，因为注释的起点就是 `//` 或 `/*`，
        片段若从那里开始，说明它整段都是注释文字。
        strict=True（字符串）：不包含起点，允许片段正好是字符串字面量本身
        （例如 `"simple-agent"`），但仍拒绝落在字面量内部。
        """
        i = bisect.bisect_right(self.starts, off) - 1
        if i < 0:
            return False
        s, e = self.ranges[i]
        if strict:
            return s < off < e
        return s <= off < e

    def overlaps(self, start, end):
        """[start,end) 是否与任一区间有交集（用于判定整段是否落在注释里）。"""
        i = bisect.bisect_left(self.starts, end)
        # 只看可能相交的前几个区间
        for s, e in self.ranges[max(0, i - 4): i + 1]:
            if s < end and start < e:
                return True
        return False
