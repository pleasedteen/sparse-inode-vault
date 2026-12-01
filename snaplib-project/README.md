# snaplib — 单机内容寻址快照库

`snaplib` 给测试基础设施团队用来封存虚拟机镜像和配套目录。它把每个版本
存进一个本地仓库，排查测试失败时可以把**任一保留版本**恢复到一个全新目录。
纯 Python 标准库实现，无第三方依赖，持久化使用 **SQLite + 本地内容寻址对象
存储**。

## 能力概览

- **封存（archive）**：递归快照源目录，支持普通文件、稀疏镜像、硬链接、
  符号链接和子目录。源目录在封存期间不被修改。
- **列版本（versions）**：列出所有已完整提交的版本。
- **恢复（restore）**：恢复到一个**新的空目录**，保留：
  - 文件字节与逻辑大小；
  - 稀疏空洞（按 extent 写入，不把零读出来填满）；
  - 硬链接关系（恢复后多个名字共享同一个 inode）；
  - 符号链接目标、权限位。
- **删除版本（delete）**：只删版本索引行，立刻从列表消失、不能再发起恢复；
  已经开始的恢复仍会按原版本完成。
- **跨库同步（sync）**：把**指定版本**（或 `latest`）发布到另一个本地仓库，
  目标可以是空库或已有库。目标用自己的索引分配版本号、用自己的 `versions`
  入口列出版本；对象按内容寻址复制（不跨目录硬链接），源库断开/删除后目标
  仍可独立恢复，并完整保留稀疏布局与硬链接关系。空库直取末版时只传该版
  生效的数据页；目标已有上一版时走增量，源库对象累计读取量远低于 256 KiB
  预算。同步与 archive/restore 一样注册带心跳的操作、预先钉选对象、支持
  暂停标记与 `SIGKILL` 重试（详见下文[跨库同步](#跨库同步sync)）。
- **回收空间（gc）**：从「所有现存版本 + 所有心跳存活的在途操作」出发做
  可达性分析，回收无任何使用者的对象。封存/恢复暂停期间，GC 仍能回收已删除
  版本独占、且在途操作用不到的载荷。
- **崩溃安全**：对象先写临时文件再原子改名，版本行最后才提交。进程被
  `SIGKILL` 后重开仓库，只能看到完整提交的版本；过期操作的心跳超时后，其
  钉选失效，GC 可继续回收无主内容。

## 仓库布局

```
repo/
├── index.db            # SQLite：versions / ops / op_objects / meta（WAL 模式）
├── lock                # 跨进程 flock
├── objects/ab/cdef…    # 内容寻址对象，文件名即 BLAKE2b-256 摘要
│   ├── <raw 4KiB 数据块>
│   └── <编码后的清单：tree / file / delta>
└── tmp/                # 对象写入暂存区（原子 rename 前），GC 会清理孤儿文件
```

设计要点：

- **去重**：每个 4 KiB 数据块和每份清单都按内容哈希存储，相同内容只存一份。
- **delta 链**：相邻版本中文件大小不变时，只记录发生变化的块；空洞布局未变
  时 delta 完全不带 extent 表，因此 96 个单页改写版本的索引增量极小。
- **硬链接**：同一 `(st_dev, st_ino)` 的多个名字复用同一份文件清单，恢复时
  先物化主成员，再用 `os.link` 建立其余名字，保证 inode 一致。
- **稀疏探测**：默认用 `SEEK_DATA/SEEK_HOLE`。打开时会在**源文件所在文件系统**
  上做一次「分散写」探针；某些挂载（部分 virtiofs/网络挂载）会对分散写做激进
  预分配并把零区谎报成数据，此时自动回退到「全零块即空洞」扫描，行为可在
  `snaplib/sparse.py` 查看。

## 启动与操作

无需安装，直接在项目根目录用模块方式运行（要求 Python 3.10+，标准库即可）：

```bash
# 封存一个目录
python -m snaplib archive  ./repo ./source --note "build-42"

# 列出版本
python -m snaplib versions ./repo

# 恢复某个版本到新目录（latest 表示最新版）
python -m snaplib restore  ./repo latest ./out
python -m snaplib restore  ./repo 3      ./out-v3

# 删除版本（空间不会立即释放，需再跑 gc）
python -m snaplib delete   ./repo 3

# 跨库同步：把源库的指定版本发布到目标库（空库或已有库均可）
python -m snaplib sync     ./src-repo ./dst-repo 97
python -m snaplib sync     ./src-repo ./dst-repo latest --note "imported-v97"

# 回收无任何使用者的对象
python -m snaplib gc       ./repo
```

常用全局参数：

| 参数 | 说明 |
| --- | --- |
| `--no-fsync` | 跳过对象 fsync，测试时更快（生产不建议） |
| `--liveness SECONDS` | 心跳超时阈值，超时的操作视为已死（默认 30s） |
| `--pause-marker FILE` | 该文件存在时 archive/restore 阻塞（心跳照常），用于中断/并发测试 |

也可作为库使用：

```python
from snaplib import Repo, VersionNotFound

with Repo("./repo") as repo:
    vid = repo.archive("./source", note="build-42")
    result = repo.restore(vid, "./out")
    if result.affected:          # 载荷缺失/损坏时不抛异常，返回受影响路径
        print("corrupt paths:", result.affected)
    repo.delete_version(vid)
    print(repo.gc())

# 跨库同步：源库的 v97 发布到目标库（路径或已打开的 Repo 均可）
with Repo("./src-repo", fsync=False) as src:
    src.store.reset_counter()    # 可选：测量本次同步的源库读取量
    info = src.sync_version("./dst-repo", 97)   # 等价于 src.sync(...)
    print(info.target_version_id, info.blocks_copied,
          f"{src.store.read_bytes / 1024:.1f} KiB read from source")

with Repo("./dst-repo") as dst:
    print(dst.list_versions())   # 目标用自己的入口、自己的版本号列出
    dst.restore("latest", "./dst-out")
```

也可以直接用模块级入口（源/目标都可以是路径或 `Repo`）：

```python
from snaplib import sync_repositories  # 又名 sync_version / sync_repo / publish_version
info = sync_repositories("./src-repo", "./dst-repo", "latest")
```

### 损坏隔离语义

恢复时若某载荷块或清单缺失/校验失败：

- 该文件（以及引用同一对象的硬链接成员、不可读子树下的所有路径）会进入
  `RestoreResult.affected`，列出**全部受影响的仓库相对路径**；
- 受影响文件不会出现在目标目录（写在临时文件里，失败即删，绝不半成品落位）；
- 其余完好文件照常恢复，目标目录里只留下完整恢复的文件。

## 一条本地测试命令

```bash
python3 tests/selftest.py
```

该命令**自带数据、无需联网、无第三方依赖**，在约 26 秒内（预算 80 秒）完成，
输出逐行可读的 `[PASS]/[FAIL]`。它会：

1. 本地生成夹具：2 GiB 逻辑稀疏镜像，首版随机写 8 MiB（2048 个 4 KiB 页），
   随后 96 版各覆盖一个不同的已写页；另有普通文件、硬链接、符号链接；
2. 封存 97 个版本并校验存储预算；
3. 恢复首/中/末三个版本，逐字节、逐 extent、逐 inode 比对独立重生成的参考树；
4. 制造「字节翻转 + 整对象删除」两类损坏，验证受影响路径清单与隔离落盘；
5. 暂停一次恢复并并发跑 GC（验证在途对象不被回收），暂停期间删除正在恢复的
   版本（验证列表立即消失、新恢复被拒、在途恢复仍完成），再删除含独占载荷的
   版本并验证 GC 真正释放空间；
6. 用子进程跑封存并 `SIGKILL`，重开仓库验证只见完整版本、过期操作被 GC 回收、
   之后仍可正常封存与恢复。

测试会自动挑选一个能正确报告稀疏空洞的文件系统（优先项目目录，回退 `/tmp`、
`/dev/shm`）。所有临时数据放在该工作目录，结束后可直接删除
（`_selftest_work/` 或 `/tmp/snaplib-selftest/`）。

### 跨库同步的专项自测

```bash
python3 tests/sync_selftest.py
```

该命令同样自带数据、无需联网、无第三方依赖，约 26 秒完成（56 项检查），
复用 `fixtures` 的 97 版本单页改写夹具，逐条验证：空库直取末版只传 2048 个
有效镜像页 + 2 个配置页（链上 96 个已被覆盖的旧基页一个都不传）；源库目录
改名断开后目标仍逐字节/逐 extent/逐 inode 恢复；目标已有 v96 时同步 v97 的
源库累计读取为 **约 110 KiB（预算 256 KiB，清单读取与校验读取都计入）**，
且只复制 1 个新页；暂停期间删除源版本并对两边并发 GC，各自回收无关数据后
续传成功、目标版本完整且源库幸存的 v96 仍可恢复；子进程写入部分对象后
`SIGKILL`，重开目标看不到残缺版本、GC  reap 死操作与暂存文件，重试后只有
一份完整导入（64 MiB 载荷逐字节一致）。

## 跨库同步（sync）

`sync` 是 snaplib 的本地跨库发布入口：把一个源仓库里**已完整提交**的版本
复制到另一个本地仓库。它不是把两个仓库目录做文件级拷贝，而是走内容寻址
对象存储与同一套清单编解码，因此目标库始终是一个结构完整、可独立使用的
snaplib 仓库。

```bash
python -m snaplib sync SRC_REPO DST_REPO VERSION   # VERSION 为版本 id 或 latest
```

库入口为 `Repo.sync_version(target, version="latest", note=None,
pause_event=None)`（别名 `Repo.sync` / `sync_to` / `publish`），以及模块级
`snaplib.sync_version(source, target, version)`（别名 `sync_repositories`、
`sync_repo`、`publish_version`）；`source`/`target` 既可以是路径也可以是
已打开的 `Repo`。返回的 `SyncResult` 带有目标版本号、复制/已存在页数、
复制字节数与本次源库读取字节数。

### 发布模型：归一化全量清单 + 只传有效页

同步时会沿该版本的 file/delta 链解析出**当前生效的块映射**（与 restore 的
`_materialize` 同一语义），然后在目标库写出一份归一化的**全量**
`FileManifest`，其 `blocks` 恰好列出该版本所有有效数据页 id，`extents`
原样保留：

- **空库直取末版**：只复制生效页。97 版夹具的 v97 有效集是 2048 个镜像页
  （1952 个首版基页 + 96 个改写页）加 2 个配置小文件块；delta 链里残留的
  96 个已被覆盖的旧基页不属于 v97，不会传输。实测空目标同步 v97 复制
  2050 页 / 8,388,690 字节，目标对象数与有效闭包一一对应。
- **稀疏布局与硬链接**：extent 表、TreeEntry 的 `mode`/`link_group` 以及
  硬链接成员共享同一文件清单 id 都逐字保留；目标用原有 `restore` 即可重建
  空洞 extent、符号链接、权限位和多名字共享 inode 的硬链接关系。
- **目标独立**：目标发布图只含归一化全量清单与有效页，不引用源库的 delta
  链对象。同步完成后把源库改名/删除，目标仍能恢复，目标自身 GC 也不会遇到
  悬空清单引用。
- **目标自己的版本号**：目标在最后一步才 `insert_version`，版本 id 由目标
  索引的 `AUTOINCREMENT` 分配（已有版本时顺延），note 默认沿用源版本 note，
  可用 `--note` 覆盖。目标用 `Repo.list_versions()` 或
  `python -m snaplib versions DST_REPO` 列出。若目标已存在相同内容根的
  版本，同步返回 `already_synced=True` 而不新增重复行。

### 增量读取预算（目标已有上一版）

目标已有 v96（同样由 sync 导入）时同步 v97：规划阶段只需把 v97 的清单链
读一遍——96 条紧凑 delta + v1 的全量磁盘清单（约 98 KiB）加各层 tree/配置
清单，共约 **106 KiB**；传输阶段对每个有效页先在**目标库**做 `exists`
探测（纯 stat，不产生源库读取），2049 个页目标已存在而跳过，只有 v97 新
改写的 1 个 4 KiB 页需要从源库 `store.get`（边读边 BLAKE2b 校验，不额外
产生字节）。重置 `source.store.read_bytes` 后实测累计 **112,590 字节
（110.0 KiB）≤ 256 KiB**；计数器统计的是 `ObjectStore.get` 读到的全部
字节，清单读取、校验哈希对应的读取与重复判定路径都包含在内。

### 暂停、删除与崩溃模型

- 同步在**源、目标两个索引**各注册一行 `sync` 操作并启动心跳线程；规划
  完成后把源版本的**完整存储闭包**（所有 tree/清单 id 以及链上出现过的
  全部数据块 id，含被后续 delta 取代的祖先页）和目标将包含的全部对象 id
  分块钉选到 `op_objects`，然后才到达第一个暂停点。
- 因此同步受理后即使暂停期间删掉源版本，源 GC 的可达集合里仍有同步钉选
  保护的完整闭包；GC 遍历在遇到已钉选节点时会跳过展开，而同步钉选的是
  完整闭包，不存在“被钉住的清单挡住其引用块”的缺口。两边 GC 都可以照常
  回收与本次同步无关的数据（自测中两边各回收约 1 MiB 独占载荷），恢复
  同步后目标版本完整；同步结束、钉选释放后，源库再 GC 即可回收被删版本
  的独占对象，源库幸存的其他版本（如 v96）仍可逐字节恢复。
- `--pause-marker FILE` 对 sync 同样有效：标记文件存在时同步在受理点和
  每个对象写入点阻塞，心跳照常；库调用可传 `pause_event=` 或在构造
  `Repo(pause_marker=...)` 时挂接。
- 对象一律先写 `tmp/obj-*` 再原子 `rename`，版本行最后提交。子进程被
  `SIGKILL` 后重开目标只能看到完整提交的版本；被杀操作的心跳超时后由
  GC `reap_stale_ops` 清除，`tmp/` 孤儿暂存文件一并清理。重试时对象写入
  幂等（已存在的内容对象直接复用），最后只提交一行完整版本——自测中
  64 MiB 用例强杀后重试，目标恰好 1 个版本且载荷哈希一致。

## 测量方法与本仓库的实测结果

自测中的关键度量都来自仓库自身的计数或文件系统统计：

- **首版仓库 ≤ 10 MiB（含索引）**：封存第 1 版后统计仓库目录全部文件字节。
  实测约 **8.96 MiB**。
- **保留全部版本比首版多 ≤ 2 MiB**：封存完 97 版后的总字节减去首版字节。
  实测增量约 **+0.45 MiB**（96 条 delta + 96 个新数据块，去重生效）。
- **冷启动恢复末版从仓库读取 ≤ 8.25 MiB（含校验读取）**：重开仓库后把
  `ObjectStore.read_bytes` 清零再恢复；读对象时边读边做 BLAKE2b 校验，校验
  不产生额外字节。实测约 **8.207 MiB**，构成为 8 MiB 数据块 + 沿 delta 链
  读取的清单（96 条紧凑 delta + file/tree 清单）。

复现这些数字：

```bash
python3 tests/selftest.py 2>&1 | grep -E "MiB|cold restore"
```

## 并发与崩溃模型（实现约定）

- 每个 archive/restore/gc 在 `ops` 表注册一行，守护线程每 2 秒刷新心跳；
- archive 边写边把对象 id 钉进 `op_objects`，restore 在任何暂停点**之前**先
  遍历整版并钉住全部所需对象；
- GC 的存活集合 = 现存版本可达对象 ∪ 心跳存活操作钉住的对象，因此暂停中的
  操作精确保护自己用到的对象，其余可照常回收；
- `delete` 与恢复的版本解析在同一个 `BEGIN IMMEDIATE` 事务里完成，删除与恢复
  之间有明确的输赢边界；
- 心跳超过 `--liveness` 未更新的操作在 GC 时被判定死亡（`reap_stale_ops`），
  其钉选不再计入存活集合；`tmp/` 里的孤儿暂存文件也会被 GC 清掉。

## 项目结构

```
snaplib/
├── __init__.py
├── __main__.py
├── cli.py            # 命令行入口（archive/versions/restore/delete/gc/sync）
├── codecs.py         # tree/file/delta 清单的紧凑二进制编解码
├── errors.py         # 异常类型
├── fixtures.py       # 本地稀疏镜像夹具生成
├── index.py          # SQLite 索引（版本、在途操作、对象钉选）
├── object_store.py   # 内容寻址对象存储 + 读字节计数
├── repo.py           # Repo：archive/versions/restore/delete/gc/sync_version
├── sync.py           # 本地跨库同步：规划有效页、归一化发布、双库钉选/暂停
└── sparse.py         # SEEK_DATA 探针与零块回退扫描
tests/
├── selftest.py       # 一条命令的端到端自测
└── sync_selftest.py  # 跨库同步专项自测（预算/稀疏/硬链接/暂停-GC/强杀重试）
```
