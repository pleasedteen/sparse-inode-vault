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
- **回收空间（gc）**：从「所有现存版本 + 所有心跳存活的在途操作」出发做
  可达性分析，回收无任何使用者的对象。封存/恢复暂停期间，GC 仍能回收已删除
  版本独占、且在途操作用不到的载荷。
- **载荷巡检（inspect）**：清单完整时启动一次巡检并返回一个**巡检编号**；
  启动瞬间锁定当时保留的版本集合，逐块校验这些版本实际使用的数据块与清单，
  报告每个缺失/损坏对象影响的**全部版本与文件路径**（硬链接的每个名字都
  单独列出）。校验结果按对象持久化：进程被 `SIGKILL` 后重开仓库，用原编号
  即可续跑，已记录结果的块直接跳过，最终产出完整报告。巡检期间删版与 GC
  照常工作（见下「巡检与删版/回收的并发语义」）。
- **崩溃安全**：对象先写临时文件再原子改名，版本行最后才提交。进程被
  `SIGKILL` 后重开仓库，只能看到完整提交的版本；过期操作的心跳超时后，其
  钉选失效，GC 可继续回收无主内容。

## 仓库布局

```
repo/
├── index.db            # SQLite：versions / ops / op_objects / meta（WAL 模式）
│                       #         + inspections / inspection_versions /
│                       #           inspection_refs / inspection_objects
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

# 回收无任何使用者的对象
python -m snaplib gc       ./repo

# 载荷巡检：启动并锁定当前保留版本，返回巡检编号
python -m snaplib inspect  ./repo
# 强杀后用原编号续跑（已持久化结果的块会被跳过）
python -m snaplib inspect  ./repo --run-id <编号>
# 只重新打印某次巡检已落库的报告，不做任何校验
python -m snaplib inspect  ./repo --run-id <编号> --report-only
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
```

### 损坏隔离语义

恢复时若某载荷块或清单缺失/校验失败：

- 该文件（以及引用同一对象的硬链接成员、不可读子树下的所有路径）会进入
  `RestoreResult.affected`，列出**全部受影响的仓库相对路径**；
- 受影响文件不会出现在目标目录（写在临时文件里，失败即删，绝不半成品落位）；
- 其余完好文件照常恢复，目标目录里只留下完整恢复的文件。

### 巡检与删版/回收的并发语义

巡检在 `ops` 表注册为带心跳的操作，把每个**待查**对象钉进 `op_objects`，
并在每个对象的校验结果持久化后立刻解绑它：

- **锁定版本快照**：启动时把当时所有完整版本的 `(版本号, 根清单 id)` 复制到
  `inspection_versions`。巡检中删除某版本只删 `versions` 行——它立即从
  `versions` 列表消失、新的恢复请求立即被拒，但巡检仍按锁定快照把该版本
  诊断完，报告照常覆盖它。
- **回收保留待查块**：待查对象始终被巡检钉住，GC 的存活集合包含这些钉选，
  因此即使某块只属于一个已删除版本，只要还没查完且仍可读，就不会被回收。
- **回收释放已查块**：每批结果落库后对应钉选即释放；若该对象已无现存版本
  或其他存活操作引用，GC 在巡检结束前就能回收它。
- **崩溃续跑**：`SIGKILL` 后心跳停止，超过 `--liveness` 的旧操作被 GC 判定
  死亡；重开仓库用同一巡检编号续跑时，已在 `inspection_objects` 里的结果
  直接跳过，缺失的引用边与钉选会重新建立，最终把报告补全。
- 巡检表（`inspections` / `inspection_versions` / `inspection_refs` /
  `inspection_objects`）随 `index.db` 一起持久化，报告可随时用
  `--report-only` 离线重打印。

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

### 巡检特性的离线验证命令

```bash
python3 tests/inspection_selftest.py
```

同样**自带数据、无需联网、无第三方依赖**，约 6 秒内（预算 80 秒）跑完，任一
断言失败即返回非零。它用本地夹具注入「字节翻转 + 整对象删除」两类损坏并
`SIGKILL` 巡检进程，逐项验证：

1. 清单完整时启动巡检并拿到编号，锁定当时保留的版本；
2. 巡检运行中删版：列表立即更新、新恢复立即被拒，而锁定快照仍被完整诊断；
3. 巡检存活期间反复 GC：待查且仍可读的块（含已删版本独占块）一律保留，
   已查完且无其他引用的块在巡检结束前即被实际回收；
4. 强杀巡检后用**原编号续跑**：跳过已持久化结果的块，补完全部校验，报告
   列出缺失/损坏对象影响的所有版本与路径（含硬链接的每个名字）；
5. 心跳过期后 GC 清理强杀操作的残留钉选并回收独占块，存活版本恢复时精确
   隔离坏路径；以及 CLI `inspect --run-id/--report-only` 的离线往返。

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

- 每个 archive/restore/gc/inspect 在 `ops` 表注册一行，守护线程每 2 秒刷新心跳；
- archive 边写边把对象 id 钉进 `op_objects`，restore 在任何暂停点**之前**先
  遍历整版并钉住全部所需对象；
- GC 的存活集合 = 现存版本可达对象 ∪ 心跳存活操作钉住的对象，因此暂停中的
  操作精确保护自己用到的对象，其余可照常回收；可达图遍历用独立的 `visited`
  去重集合，保证即便某对象已被钉住，它引用的子对象仍会被完整遍历到；
- inspect 启动时把保留版本快照进 `inspection_versions`，把每个对象→(版本,
  路径) 边写入 `inspection_refs`（硬链接每个名字一行，delta 链整条展开），
  待查对象钉进 `op_objects`；每批校验结果写入 `inspection_objects` 后即解绑
  对应钉选，所以 GC 能在巡检结束前回收已查完且无其他用途的对象，而待查块
  始终受保护；
- `delete` 与恢复的版本解析在同一个 `BEGIN IMMEDIATE` 事务里完成，删除与恢复
  之间有明确的输赢边界；巡检不依赖 `versions` 行，删版后仍按快照完成诊断；
- 心跳超过 `--liveness` 未更新的操作在 GC 时被判定死亡（`reap_stale_ops`），
  其钉选不再计入存活集合；`tmp/` 里的孤儿暂存文件也会被 GC 清掉。巡检被
  `SIGKILL` 后用原编号重开即可续跑，已落库的对象结果不会重复校验。

## 项目结构

```
snaplib/
├── __init__.py
├── __main__.py
├── cli.py            # 命令行入口
├── codecs.py         # tree/file/delta 清单的紧凑二进制编解码
├── errors.py         # 异常类型
├── fixtures.py       # 本地稀疏镜像夹具生成
├── index.py          # SQLite 索引（版本、在途操作、对象钉选、巡检表）
├── object_store.py   # 内容寻址对象存储 + 读字节计数
├── repo.py           # Repo：archive/versions/restore/delete/gc/inspect
└── sparse.py         # SEEK_DATA 探针与零块回退扫描
tests/
├── selftest.py             # 一条命令的端到端自测
└── inspection_selftest.py  # 巡检特性的离线损坏/强杀/续跑/回收自测
```
