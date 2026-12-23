// Package i18n 提供 VerdorDaemon 纯 Go（CGO_ENABLED=0）零运行时磁盘 IO 的双语本地化底座（design/0080 §3.3）。
//
// 本包通过 //go:embed 在编译期加载内嵌的 zh-CN / en-US JSON 词典，基于已锁定的
// golang.org/x/text/language.Matcher 完成 BCP-47 语言协商（首期支持 zh-CN 与 en-US，
// zh-TW / zh-HK 映射至 zh-CN，未知语言统一回落 en-US），并使用纯字面 {param} 扫描替换器
// （严禁使用 text/template，彻底免疫模板注入 SSTI）。
//
// 所有词典查询与插值函数均只读访问初始化期冻结的只读映射，并发安全无锁争用。
package i18n
