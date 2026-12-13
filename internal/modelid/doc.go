// Package modelid 定义建会与外部驱动共用的模型标识规则。
//
// 调用方先按驱动语法拆分供应商与模型，再用 [StripProviderPrefix] 去掉
// 重复的同名供应商。其他前缀可能属于模型本身，不能任意拆分或移除。
// 本包不访问模型目录，不持有状态。
package modelid
