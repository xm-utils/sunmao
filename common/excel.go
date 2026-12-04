package common

import (
	"encoding/csv"
	"fmt"
	"io"
	"sync"
)

type Excel struct {
	Header   []string
	dataChan chan [][]string
	Writer   io.Writer
	bufSize  int   // channel缓冲区大小
	pageSize int32 // 每页数据量
}

// NewExcel 创建Excel导出器
// header: CSV表头
// w: 输出流
// bufSize: channel缓冲区大小，建议根据数据量设置（默认100）
// pageSize: 每页查询数据量，用于分页加载（默认500）
func NewExcel(header []string, w io.Writer, bufSize ...int) *Excel {
	size := 100 // 默认缓冲区大小
	if len(bufSize) > 0 && bufSize[0] > 0 {
		size = bufSize[0]
	}
	return &Excel{
		Header:   header,
		dataChan: make(chan [][]string, size),
		Writer:   w,
		bufSize:  size,
		pageSize: 500, // 默认每页500条
	}
}

// SetPageSize 设置每页查询数据量
func (e *Excel) SetPageSize(pageSize int32) *Excel {
	if pageSize > 0 {
		e.pageSize = pageSize
	}
	return e
}

// Export 异步导出数据到CSV（带分页查询）
// countFunc: 查询数据总数的函数
// dataFunc: 分页数据加载函数，接收页码和每页数量，返回二维字符串数组
func (e *Excel) ExportWithPage(countFunc func() int64, dataFunc func(page, pageSize int32) [][]string) error {
	writer := csv.NewWriter(e.Writer)
	defer writer.Flush()

	// 写入表头
	if err := writer.Write(e.Header); err != nil {
		return fmt.Errorf("write header error: %v", err)
	}

	// 查询数据总数
	total := countFunc()
	if total <= 0 {
		return nil // 没有数据，直接返回
	}

	// 计算总页数
	totalPages := int((total + int64(e.pageSize) - 1) / int64(e.pageSize))

	// 用于等待数据加载完成
	var wg sync.WaitGroup
	wg.Add(1)

	// 启动数据加载协程
	go func() {
		defer wg.Done()
		defer close(e.dataChan) // 数据加载完成后关闭channel

		// 分页查询数据
		for page := 1; page <= totalPages; page++ {
			data := dataFunc(int32(page), e.pageSize)
			// 如果返回nil或空数组，表示该页无数据，继续下一页
			if len(data) == 0 {
				continue
			}
			e.dataChan <- data
		}
	}()

	// 启动数据写入协程
	writeErr := make(chan error, 1)
	go func() {
		defer close(writeErr)
		for rows := range e.dataChan {
			for _, row := range rows {
				if err := writer.Write(row); err != nil {
					writeErr <- fmt.Errorf("write data error: %v", err)
					return
				}
			}
			// 定期flush，避免内存占用过大
			writer.Flush()
			if err := writer.Error(); err != nil {
				writeErr <- fmt.Errorf("flush error: %v", err)
				return
			}
		}
	}()

	// 等待数据加载完成
	wg.Wait()

	// 等待写入完成并获取错误
	if err := <-writeErr; err != nil {
		return err
	}

	// 最后一次flush确保所有数据写入
	writer.Flush()
	if err := writer.Error(); err != nil {
		return fmt.Errorf("final flush error: %v", err)
	}

	return nil
}

// Export 异步导出数据到CSV（兼容旧版本，不使用分页）
// dataFunc: 数据加载函数，返回二维字符串数组，返回nil或空数组表示数据加载完成
func (e *Excel) Export(dataFunc func() [][]string) error {
	writer := csv.NewWriter(e.Writer)
	defer writer.Flush()

	// 写入表头
	if err := writer.Write(e.Header); err != nil {
		return fmt.Errorf("write header error: %v", err)
	}

	// 用于等待数据加载完成
	var wg sync.WaitGroup
	wg.Add(1)

	// 启动数据加载协程
	go func() {
		defer wg.Done()
		defer close(e.dataChan) // 数据加载完成后关闭channel

		for {
			data := dataFunc()
			// 如果返回nil或空数组，表示数据加载完成
			if len(data) == 0 {
				break
			}
			e.dataChan <- data
		}
	}()

	// 启动数据写入协程
	writeErr := make(chan error, 1)
	go func() {
		defer close(writeErr)
		for rows := range e.dataChan {
			for _, row := range rows {
				if err := writer.Write(row); err != nil {
					writeErr <- fmt.Errorf("write data error: %v", err)
					return
				}
			}
			// 定期flush，避免内存占用过大
			writer.Flush()
			if err := writer.Error(); err != nil {
				writeErr <- fmt.Errorf("flush error: %v", err)
				return
			}
		}
	}()

	// 等待数据加载完成
	wg.Wait()

	// 等待写入完成并获取错误
	if err := <-writeErr; err != nil {
		return err
	}

	// 最后一次flush确保所有数据写入
	writer.Flush()
	if err := writer.Error(); err != nil {
		return fmt.Errorf("final flush error: %v", err)
	}

	return nil
}
