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

### 多进程交错验收

```bash
python3 tests/mp_stress.py            # 完整场景（约 1 分钟，含 40s 混战）
MP_DURATION=15 python3 tests/mp_stress.py   # 缩短混战窗口
```

该 harness 用**真实 OS 进程**（`subprocess` 重新拉起本文件的 `--worker`
模式）在同一个仓库上交错运行 3 个封存、3 个恢复、2 个删版、2 个 GC 进程，
并包含四个确定性场景：暂停封存时 GC 释放无关已删载荷且新老依赖都能支撑提交后
恢复；暂停恢复 + 删版的列表/拒绝/已受理完成边界；`SIGKILL` 中途封存后的重开
与残留回收；以及混战结束后所有幸存版本的台账哈希校验。它要求仓库位于
跨进程锁可靠的文件系统（`/tmp`、`/dev/shm` 等；某些 FUSE/网络挂载上
`flock` 与 SQLite 写锁都不跨进程生效，自测会自动回退到 `/tmp`）。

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

- 每个 archive/restore/gc 在 `ops` 表注册一行，守护线程立即刷新一次心跳，之后按
  `min(2s, liveness/4)` 的间隔刷新（短 `--liveness` 的中断测试也不会误判存活）；
- **写屏障（write barrier）**：`Index.barrier()` 是一个 `BEGIN IMMEDIATE`
  事务临界区，跨进程/跨线程由 SQLite 写锁（`busy_timeout`）串行化。所有「根集合
  变更 + 文件系统可见性」配对都在同一个屏障内完成：
  - archive 每写一个对象，`Repo._put` 在**同一个屏障**里完成对象原子 rename 与
    `op_objects` 钉选——对象不存在「已落盘但未声明归属」的窗口；
  - archive 开始时在屏障内捕获当前最新版本根并钉选，随后遍历钉住整棵旧依赖图
    （tree/file/delta 链与数据块），因此并发删旧版 + GC 不会抽走 delta 复用的
    旧依赖；
  - restore 的「解析版本 + 钉根」、`delete_version` 的「SELECT+DELETE」、
    GC 的「标记 + 清扫 + 清 tmp」各自都是一个屏障临界区；
- GC 在**自己的屏障内**重新读取权威根集合（现存版本根 ∪ 心跳存活操作的钉选）
  并完成可达性遍历与删除，不再使用屏障外冻结的快照；钉选的 manifest 根会被
  继续展开其依赖（钉选原始数据块则为终端节点）。因此 GC 与并发提交的
  archive/受理中的 restore 之间没有快照缺口；
- GC 的存活集合 = 现存版本可达对象 ∪ 心跳存活操作钉住的对象，所以暂停中的
  archive/restore 精确保护自己用到的对象，无关的已删载荷仍可被同一轮 GC 回收；
- `delete` 与恢复的版本解析在同一个 `BEGIN IMMEDIATE` 事务里完成，删除与恢复
  之间有明确的输赢边界：删除提交后列表立即消失、新恢复抛 `VersionNotFound`
  （CLI 退出码 3）；先提交钉根的恢复即已受理，即使版本行随后被删、GC 并发，
  也凭钉选与 GC 屏障内的图遍历完整完成；
- 心跳超过 `--liveness` 未更新的操作在 GC 时被判定死亡（`reap_stale_ops`），
  其钉选不再计入存活集合；`tmp/` 里的孤儿暂存文件在 GC 屏障内清理
  （活动 `_put` 临界区不可能同时持有 `obj-*` 暂存文件）；
- 稀疏能力探针会在**源目录**内短暂创建 `.snap-probe-*` 文件；封存遍历与硬链接
  扫描一律跳过该前缀并容忍其在并发封存同一源目录时消失；
- 崩溃安全：对象先写临时文件再原子改名，版本行最后才提交。进程被
  `SIGKILL` 后重开仓库，只能看到完整提交的版本；未提交 archive 已改名的对象
  与其过期 op 钉选在心跳超时后由 GC 回收，`tmp/` 残留一并清理。

## 项目结构

```
snaplib/
├── __init__.py
├── __main__.py
├── cli.py            # 命令行入口
├── codecs.py         # tree/file/delta 清单的紧凑二进制编解码
├── errors.py         # 异常类型
├── fixtures.py       # 本地稀疏镜像夹具生成
├── index.py          # SQLite 索引（版本、在途操作、对象钉选）
├── object_store.py   # 内容寻址对象存储 + 读字节计数
├── repo.py           # Repo：archive/versions/restore/delete/gc
└── sparse.py         # SEEK_DATA 探针与零块回退扫描
tests/
├── selftest.py       # 一条命令的端到端自测（功能/预算/损坏/中断）
└── mp_stress.py      # 本地多进程交错验收（暂停/删版/GC/强杀/进程混战）
```
