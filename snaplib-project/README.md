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
├── index.db            # SQLite：versions / ops / op_pin_batches / meta（WAL 模式，1 KiB 页）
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
- **重复覆盖链压缩**：GC 在可达性分析前检查 delta 链；若同一块区间被多个版本
  反复覆盖（例如 16 版都改写同一 256 KiB），就把链折叠成一条相对末端全量清单的
  累积 delta，并重写对应 tree/version root。这样中间代数据块和旧 delta 清单会在
  同一次 GC 中成为无主对象；普通“每版改不同页”的链不会被重写。
- **长读事务下的 WAL 预算**：报表可以一直持有 SQLite 只读快照；WAL 中的旧帧会
  被该快照保留，`TRUNCATE` checkpoint 也可能等待读者。热路径因此只做非阻塞的
  `PASSIVE` checkpoint，钉选记录按批次编码成固定 32 字节 id 的 BLOB，索引使用
  1 KiB 页，避免短操作产生大量随机索引行和 WAL 帧。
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

该命令**自带数据、无需联网、无第三方依赖**，在当前环境约 29 秒内（预算 80 秒）
完成，输出逐行可读的 `[PASS]/[FAIL]`。它会：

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

另有一个针对长读事务和滚动封存的回归脚本：

```bash
python3 tests/rqq_scenario.py
# 可选参数：版本数（默认16）和工作目录
python3 tests/rqq_scenario.py 16 /tmp/rqq-scenario
```

它构造 64 MiB 逻辑、4 MiB 实写的镜像，连续封存 16 版并每版覆盖同一 256 KiB
段、封存后删除上一版；报表的 SQLite 只读事务和首版恢复暂停都保持打开时执行
GC，断言仓库文件总量 ≤ 6 MiB、旧报表仍解析首版、暂停恢复可逐字节取回首版，
重开后只能列出末版且可完整恢复。当前环境实测 GC 后、两个读者仍活跃时仓库为
**6,025,491 字节（5.75 MiB）**；若按“首版 + 16 个后续版本”共 17 版运行，
实测 **6,116,667 字节（5.83 MiB）**。

## 测量方法与本仓库的实测结果

自测中的关键度量都来自仓库自身的计数或文件系统统计：

- **首版仓库 ≤ 10 MiB（含索引）**：封存第 1 版后统计仓库目录全部文件字节。
  当前实现实测约 **8.30 MiB**。
- **保留全部版本比首版多 ≤ 2 MiB**：封存完 97 版后的总字节减去首版字节。
  实测增量约 **+0.47 MiB**（96 条 delta + 96 个新数据块，去重生效）。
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
- archive 边写边把对象 id 按批次钉进 `op_pin_batches`（每批是固定 32 字节 id
  拼接的 BLOB），restore 在任何暂停点**之前**先遍历整版并钉住全部所需对象；
- GC 先折叠有重复同段覆盖的 delta 链，再以「现存版本可达对象 ∪ 心跳存活操作
  钉住的对象」为存活集合，因此暂停中的操作精确保护自己用到的对象，其余可照常
  回收；
- `delete` 与恢复的版本解析在同一个 `BEGIN IMMEDIATE` 事务里完成，删除与恢复
  之间有明确的输赢边界；
- 心跳超过 `--liveness` 未更新的操作在 GC 时被判定死亡（`reap_stale_ops`），
  其钉选不再计入存活集合；`tmp/` 里的孤儿暂存文件也会被 GC 清掉。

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
├── selftest.py       # 一条命令的端到端自测
└── rqq_scenario.py    # 长读事务 + 16 版同段覆盖 + GC 空间预算回归
```
