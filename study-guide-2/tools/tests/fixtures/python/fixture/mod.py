# 定位夹具（fixture），不是业务实现，也不参与运行。
#
# 用途：验证 Python 侧的 ast+tokenize 定位与「只出现在文档字符串里不算命中」。
# 语句形状取自仓库真实代码（await 解析附件、条件判断），没有业务逻辑。


async def load(session, refs):
    """文档字符串里的假语句：if len(refs) > 5 and len(session) > 5:"""
    if len(refs) > 0 and len(session) > 0:
        resolved = await resolve_many(refs, session)
        return resolved
    return []
