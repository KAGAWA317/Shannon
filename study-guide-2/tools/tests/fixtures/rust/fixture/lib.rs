// 定位夹具（fixture），不是业务实现，也不参与编译。
//
// 用途：验证 Rust 词法扫描必须正确处理
//   1) 可嵌套块注释（内层 /* */ 不能提前结束外层）
//   2) 原始字符串 r#"..."#（里面的假语句不算命中）
//   3) 生命周期 'a（不能被当成字符字面量，否则后面整段代码会被吞进字符串）
// 语句形状取自仓库真实代码（send().await 后面接 map_err）。

/* 外层块注释开始
   /* 内层块注释 */
   这里藏着一句：let hidden = request.send().await;
*/
pub struct Holder<'a> {
    pub name: &'a str,
}

impl<'a> Holder<'a> {
    pub async fn run(&self, request: Request) -> Result<Response> {
        let body = r#"{"note":"let fake = 1;"}"#;
        let response = request.send().await.map_err(|e| {
            AgentError::NetworkError(format!("failed: {}", e))
        })?;
        Ok(response)
    }
}
