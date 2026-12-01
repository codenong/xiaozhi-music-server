# xiaozhi-music-server

高并发本地音乐库 Server（Go 单二进制轻进程），用于持久化保存已验证的高质量原唱歌曲（SQLite WAL + MP3 文件），支撑 500 人并发检索与 `sendfile` 零拷贝流式播放。

## 快速启动

```bash
go mod tidy
go build -o music-server ./cmd/music-server

LISTEN_ADDR=":8090" \
BASE_URL="http://192.168.1.100:8090" \
DATA_DIR="./data" \
MAX_DISK_GB="50" \
DOWNLOAD_WORKERS="10" \
./music-server
```

## 目录说明

- `schema.sql`：SQLite WAL 表结构与索引定义
- `data/music.db`：已通过 `schema.sql` 预初始化的 SQLite 数据库
- `cmd/music-server/main.go`：服务入口与优雅停机
- `internal/store/`：SQLite 读写分离连接池（`readDB` 32 并发读 + `writeDB` 单连接串行写）与 LRU 淘汰
- `internal/index/`：`sync.RWMutex` 内存热索引与多维打分检索
- `internal/ingest/`：`singleflight` + 有界 Worker 池异步下载、MP3 魔数与大小校验、原子落盘
- `internal/metrics/`：Range 去重与播放统计异步批量聚合
- `internal/api/`：`net/http` 路由与 `http.ServeContent` 零拷贝推流
