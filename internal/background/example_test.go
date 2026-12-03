package background_test

import (
	"context"
	"fmt"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/background"
)

func ExampleByteRingBuffer() {
	ring := background.NewByteRingBuffer(8)
	end1 := ring.Write([]byte("hello "))
	data1, latest1, trunc1 := ring.ReadSince(0)
	fmt.Printf("step1=%q end=%d latest=%d trunc=%v\n", string(data1), end1, latest1, trunc1)

	end2 := ring.Write([]byte("verdor!"))
	data2, latest2, trunc2 := ring.ReadSince(2)
	fmt.Printf("step2=%q end=%d latest=%d trunc=%v\n", string(data2), end2, latest2, trunc2)

	// Output:
	// step1="hello " end=6 latest=6 trunc=false
	// step2=" verdor!" end=13 latest=13 trunc=true
}

func ExampleNewBackgroundManager() {
	mgr := background.NewBackgroundManager(background.ManagerConfig{
		DaemonEpoch: "epoch-example",
	})
	defer func() {
		_ = mgr.KillAll()
	}()

	resp, err := mgr.ListBackgroundTasks(context.Background(), &corev1.ListBackgroundTasksRequest{})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println("tasks:", len(resp.GetTasks()))

	// Output:
	// tasks: 0
}
