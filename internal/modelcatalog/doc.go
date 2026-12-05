// Package modelcatalog 实现 VerdorDaemon 的远端模型元信息目录拉取、本地精简缓存与多级归一化匹配。
//
// 本包面向 `https://models.dev/api.json` 公开模型目录提供只读消费能力：
//   - 使用标准库 net/http + encoding/json，零外部第三方依赖；
//   - 支持 ETag（If-None-Match -> 304）条件请求与 TTL（默认 24 小时）后台非阻塞刷新；
//   - 仅提取体积精简的能力与限额字段落盘至宿主机私有目录（0700 目录 / 0600 文件 / 拒绝符号链接），
//     离线或远端异常时自动回退已有本地缓存而不阻断守护进程启动；
//   - 提供四级模型 ID 归一化匹配，用于自动补全 models.json 缺省字段，并为外部执行引擎提供上下文窗口、
//     最大输出、输入输出模态、推理档位与百万 Token 单价元信息。
package modelcatalog
