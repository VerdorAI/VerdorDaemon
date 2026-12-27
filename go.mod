module github.com/VerdorAI/VerdorDaemon

go 1.26.0

require (
	github.com/Microsoft/go-winio v0.6.2
	github.com/bamboo-services/bamboo-agent v0.0.2
	github.com/bamboo-services/bamboo-base-go/application/v2 v2.0.0-rc.3
	github.com/bamboo-services/bamboo-base-go/foundation/v2 v2.0.0-rc.3
	github.com/bamboo-services/bamboo-base-go/plugins/database/adapter/sqlite/v2 v2.0.0-rc.3
	github.com/bamboo-services/bamboo-base-go/plugins/grpc/v2 v2.0.0-rc.3
	github.com/bamboo-services/bamboo-base-go/plugins/scheduler/v2 v2.0.0-rc.3
	github.com/bamboo-services/bamboo-messages v1.2.1
	github.com/bluekeyes/go-gitdiff v0.9.0
	github.com/charmbracelet/x/xpty v0.1.4
	github.com/cli/go-gh/v2 v2.16.2
	github.com/coder/acp-go-sdk v0.20.0
	github.com/coder/websocket v1.8.15
	github.com/flynn/noise v1.1.0
	github.com/fsnotify/fsnotify v1.10.1
	github.com/git-pkgs/gitignore v1.4.0
	github.com/google/uuid v1.6.0
	github.com/hashicorp/yamux v0.1.2
	github.com/tetratelabs/wazero v1.12.0
	golang.org/x/net v0.63.0
	golang.org/x/sys v0.50.0
	golang.org/x/text v0.44.0
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260715232425-e75dac1f907d
	google.golang.org/grpc v1.84.0
	google.golang.org/protobuf v1.36.12
	gorm.io/gorm v1.31.2
	modernc.org/sqlite v1.53.0
)

require (
	github.com/aymanbagabas/go-osc52/v2 v2.0.1 // indirect
	github.com/bamboo-services/bamboo-base-go/common v1.0.0-202607011542 // indirect
	github.com/bamboo-services/bamboo-base-go/defined v1.0.0-202607011542 // indirect
	github.com/bamboo-services/bamboo-base-go/plugins/database/v2 v2.0.0-rc.3 // indirect
	github.com/charmbracelet/x/conpty v0.2.0 // indirect
	github.com/charmbracelet/x/term v0.2.2 // indirect
	github.com/charmbracelet/x/termios v0.1.1 // indirect
	github.com/cli/safeexec v1.0.1 // indirect
	github.com/cli/shurcooL-graphql v0.0.4 // indirect
	github.com/creack/pty v1.1.24 // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/henvic/httpretty v0.2.0 // indirect
	github.com/jinzhu/inflection v1.0.0 // indirect
	github.com/jinzhu/now v1.1.5 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/libtnb/sqlite v1.2.0 // indirect
	github.com/lucasb-eyer/go-colorful v1.4.1 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/muesli/termenv v0.16.0 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/rivo/uniseg v0.4.7 // indirect
	github.com/robfig/cron/v3 v3.0.1 // indirect
	github.com/thlib/go-timezone-local v0.0.8 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/term v0.48.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	modernc.org/libc v1.73.4 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
)

// 本地联调指向尚未打 Tag 发布的 bamboo-messages v1.2.2 源码；发版前移除并升至 v1.2.2。
replace github.com/bamboo-services/bamboo-messages => ../../bamboo-services/bamboo-messages
