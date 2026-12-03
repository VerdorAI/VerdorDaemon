package supervisor_test

import (
	"fmt"
	"os/exec"

	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

func ExampleNewProcessSupervisor() {
	sup, err := supervisor.NewProcessSupervisor("", "epoch-demo")
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println("tracked:", len(sup.Snapshot()))
	// Output:
	// tracked: 0
}

func ExampleConfigureCommand() {
	cmd := exec.Command("echo", "verdor")
	supervisor.ConfigureCommand(cmd, false)
	fmt.Println("configured:", cmd.SysProcAttr != nil)
	// Output:
	// configured: true
}
