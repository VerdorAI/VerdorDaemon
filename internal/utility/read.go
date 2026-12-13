package utility

import (
	"errors"
	"io"
	"math"
)

// ReadLimited 最多返回 limit 字节，并多读至多一个字节判断是否超限。
// 零上限仍探测输入，负上限或读取失败返回错误且不返回部分数据。调用方负责关闭 r。
func ReadLimited(r io.Reader, limit int64) (data []byte, exceeded bool, err error) {
	if limit < 0 {
		return nil, false, errors.New("negative read limit")
	}
	if limit < math.MaxInt64 {
		r = io.LimitReader(r, limit+1)
	}
	data, err = io.ReadAll(r)
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > limit {
		return data[:limit:limit], true, nil
	}
	return data, false, nil
}
