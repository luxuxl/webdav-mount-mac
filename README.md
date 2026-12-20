# webdav-mount-mac

在 macOS 上把 WebDAV 挂载成一块磁盘。思路与 FUSE-T 相同：**用户态 NFSv3 服务器 + WebDAV 客户端**，通过 `mount_nfs` 挂到系统，不依赖内核扩展、不依赖 rclone。

```
WebDAV(HTTPS) --HTTP--> [webdav-mount] --NFSv3(127.0.0.1)--> mount_nfs --> 挂载点
```

## 特性

- **按需下载**：浏览/列目录/`ls`/`stat` 只读元数据，不下载内容；真正读取文件时才下载
- 占位文件显示真实大小和 mtime（稀疏文件，逻辑 size 正确、磁盘占用 0）
- 读写完整：新建、追加、重命名、删除均同步回 WebDAV；下载一次后走本地缓存
- 自定义 Finder 磁盘名和侧栏服务器名（通过 `/etc/hosts` 别名）
- 写入先落本地缓存，稍后异步同步回 WebDAV
- `soft` 挂载：断网快速报错不假死，重新打开自动重试

## 安装

**Homebrew**（推荐，Apple Silicon）：

```bash
brew tap luxuxl/tap
brew trust luxuxl/tap        # 新 tap 首次需信任
brew install webdav-mount-mac
```

**预编译二进制**（不用 Homebrew 的话）：

```bash
# 从 https://github.com/luxuxl/webdav-mount-mac/releases/latest 下载
# webdav-mount-<版本>-arm64.tar.gz，然后：
tar -xzf webdav-mount-*.tar.gz
sudo install -m 755 webdav-mount /usr/local/bin/
```

**从源码构建**（需要 Go 1.25+）：

```bash
git clone https://github.com/luxuxl/webdav-mount-mac.git
cd webdav-mount-mac && go build -o webdav-mount .
```

依赖库：`willscott/go-nfs`、`studio-b12/gowebdav`、`go-git/go-billy/v5`。运行时只需 `webdav-mount` 一个二进制（8.9 MB），无需 Go。

## 用法

直接运行二进制。`--remote-path` 指定要挂载的远端文件夹，`--volume-path` 指定本地挂载点（路径最后一段即 Finder 磁盘名）：

```bash
sudo sh -c 'echo "127.0.0.1 NAS" >> /etc/hosts'   # 首次需加服务器名解析
sudo webdav-mount \
  -url 'https://你的NAS:5006/' -user 用户名 -pass 密码 -insecure \
  --server-name NAS --remote-path '/要挂载的文件夹' --volume-path '/Volumes/要挂载的文件夹' &
```

点开 `/Volumes/要挂载的文件夹` 即是远端该文件夹的内容。核心参数：

| 参数 | 作用 |
|---|---|
| `--remote-path` | 挂哪个远端文件夹（其下内容成为卷根）|
| `--volume-path` | 挂到本地哪里；路径最后一段即 Finder 磁盘名 |
| `--server-name` | 可选，侧栏服务器名（默认 NAS，写 `/etc/hosts`）|

Finder 里网络卷的层级是固定的 `服务器 → 磁盘 → 文件`：
```
NAS:/
  └── 💽 要挂载的文件夹     ← volume-path 最后一段
        └── ...             ← remote-path 里的内容
```

卸载：
```bash
sudo umount -f '/Volumes/要挂载的文件夹'
# 然后结束对应的 webdav-mount 进程
```

## 全部参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `-url` | 无（必填）| WebDAV 地址 |
| `-user` / `-pass` | 无（必填）| 账号密码 |
| `-insecure` | false | 跳过 TLS 校验（自签证书需要）|
| `--remote-path` | `/` | 挂哪个远端文件夹作为卷根 |
| `--volume-path` | `/Volumes/NAS` | 本地挂载路径；最后一段即磁盘名 |
| `--server-name` | `NAS` | 侧栏服务器名（写 `/etc/hosts`）|
| `-no-hosts` | false | 不改 hosts（侧栏显示 localhost）|
| `-listen` | `127.0.0.1:52199` | NFS 监听地址 |
| `-warmup-depth` | `3` | 启动时后台预列的目录层级（0 关闭；越大冷进入越快但启动预热久）|
| `-dir-cache-ttl` | `30` | 目录缓存刷新间隔（秒）。打开文件夹时若缓存超时会重新列远端，从而看到其他设备的改动；0 关闭刷新 |
| `-install-login` | false | 用当前参数安装一个开机自启的 LaunchDaemon，然后退出（需 sudo）|
| `-uninstall-login` | false | 卸载当前卷对应的 LaunchDaemon，然后退出（需 sudo）|
| `-cache` | `~/.webdav-mount/cache` | 本地镜像缓存目录（建议指定 `/tmp/<名>` 避免占用家目录）|
| `-debug` | false | 调试日志 |

旧参数 `-name` / `-remote` / `-volume-name` / `-mount` 仍作别名兼容。

## 已知限制

- 写入是延迟同步：写完本地可读，远端约 1.5s 后同步；发 SIGTERM 可触发强制同步
- 远端被其他设备改动后，本地在 `-dir-cache-ttl`（默认 30 秒）内可能仍是旧内容；打开文件夹触发刷新后可见。直接对已缓存文件 `cat` 不触发刷新（Finder 浏览一定会列目录，故无影响）
- 远端把**文件改成同名目录**（或反向）时，本地可能短暂不更新（NFS 文件句柄缓存的固有限制，极边缘场景）
- 无并发冲突检测：多客户端同改一文件以最后 PUT 为准
- 缓存占用本地磁盘（约等于访问过的文件总量）
- 不支持符号链接（WebDAV 无标准符号链接语义）

## 登录启动

用 `-install-login` 把当前挂载配置装成开机自启（生成 LaunchDaemon 并加载），`-uninstall-login` 卸载：

```bash
# 开启登录启动（用当前这次的命令参数作为自启配置）
sudo webdav-mount -url '...' -user ... -pass ... -insecure \
  --server-name NAS --remote-path '/文件夹' --volume-path '/Volumes/文件夹' \
  -install-login

# 关闭登录启动（按卷名定位，参数只需给对 volume-path）
sudo webdav-mount --volume-path '/Volumes/文件夹' -uninstall-login
```

自启的 Label 为 `com.luxury.webdavmount.<卷名>`，配置文件在 `/Library/LaunchDaemons/`。

## 致谢

本项目由 Tencent Hunyuan Hy（AI 助手）协作开发与测试。
