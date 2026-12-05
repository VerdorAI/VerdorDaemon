module github.com/VerdorAI/VerdorDaemon

go 1.26.0

require (
	github.com/bamboo-services/bamboo-agent v0.0.2
	github.com/bamboo-services/bamboo-base-go/application/v2 v2.0.0
	github.com/bamboo-services/bamboo-base-go/foundation/v2 v2.0.0
	github.com/bamboo-services/bamboo-base-go/plugins/database/adapter/sqlite/v2 v2.0.0
	github.com/bamboo-services/bamboo-base-go/plugins/grpc/v2 v2.0.0
	github.com/bamboo-services/bamboo-messages v0.8.10
	github.com/bluekeyes/go-gitdiff v0.9.0
	github.com/charmbracelet/x/xpty v0.1.4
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
	google.golang.org/grpc v1.84.0
	google.golang.org/protobuf v1.36.12
	gorm.io/gorm v1.31.2
)

require (
	github.com/bamboo-services/bamboo-base-go/common v1.0.0-202607011542 // indirect
	github.com/bamboo-services/bamboo-base-go/defined v1.0.0-202607011542 // indirect
	github.com/bamboo-services/bamboo-base-go/plugins/database/v2 v2.0.0 // indirect
	github.com/charmbracelet/x/conpty v0.2.0 // indirect
	github.com/charmbracelet/x/term v0.2.2 // indirect
	github.com/charmbracelet/x/termios v0.1.1 // indirect
	github.com/creack/pty v1.1.24 // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/jinzhu/inflection v1.0.0 // indirect
	github.com/jinzhu/now v1.1.5 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/libtnb/sqlite v1.2.0 // indirect
	github.com/mattn/go-isatty v0.0.22 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260715232425-e75dac1f907d // indirect
	modernc.org/libc v1.73.4 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
	modernc.org/sqlite v1.53.0 // indirect
)

replace (
	github.com/bamboo-services/bamboo-base-go/application/v2 => ../../bamboo-service/bamboo-base/application
	github.com/bamboo-services/bamboo-base-go/foundation/v2 => ../../bamboo-service/bamboo-base/foundation
	github.com/bamboo-services/bamboo-base-go/plugins/async/v2 => ../../bamboo-service/bamboo-base/plugins/async
	github.com/bamboo-services/bamboo-base-go/plugins/cache/v2 => ../../bamboo-service/bamboo-base/plugins/cache
	github.com/bamboo-services/bamboo-base-go/plugins/database/adapter/sqlite/v2 => ../../bamboo-service/bamboo-base/plugins/database/adapter/sqlite
	github.com/bamboo-services/bamboo-base-go/plugins/database/v2 => ../../bamboo-service/bamboo-base/plugins/database
	github.com/bamboo-services/bamboo-base-go/plugins/grpc/v2 => ../../bamboo-service/bamboo-base/plugins/grpc
)
