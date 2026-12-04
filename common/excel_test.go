package common

import (
	"fmt"
	"os"
	"testing"
	"time"
)

func TestExcel_Export(t *testing.T) {
	file, err := os.Create("test.csv")
	if err != nil {
		t.Fatal(err)
		return
	}
	defer file.Close()
	excel := NewExcel([]string{"ID", "Name", "Age"}, file)
	var total = 0
	if err = excel.Export(func() [][]string {
		time.Sleep(30 * time.Millisecond)
		if total >= 100000 {
			return nil
		}
		var data [][]string
		for i := 0; i < 1000; i++ {
			data = append(data, []string{fmt.Sprintf("%d", i), "张三", "18"})
		}
		total += 1000
		return data
	}); err != nil {
		t.Fatal(err)
		return
	}

	fmt.Println("done")
}
