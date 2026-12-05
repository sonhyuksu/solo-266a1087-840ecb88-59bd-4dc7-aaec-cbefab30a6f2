# 单卷块搬移 API（FastAPI + SQLite）

卷管理服务：把一个虚拟磁盘卷建模为固定 **4 KiB** 块的线性数组，块地址（LBA）从 0 开始。
分配状态与块内容都保存在 SQLite 中，支持区间空洞/已分配块查询，以及两段可重叠的区间搬移。

## 1. 数据模型与语义

- 表 `blocks(lba INTEGER PRIMARY KEY, data BLOB NOT NULL)`：**有行 = 已分配，无行 = 空洞（hole）**。
- 写入一个**全零块也会保留行**，因此全零块算作已分配，不是空洞。
- 表 `allocated_extents(start INTEGER PRIMARY KEY, end INTEGER NOT NULL)`：已分配块的
  **极大连续区段**（闭区间），与 `blocks` 在同一事务内增量维护，供精简查询使用。
  打开只有 `blocks` 的旧数据卷时，会一次性从 `blocks` 构建该索引。
- 卷容量由环境变量 `VOLUME_BLOCKS`（块数）决定，默认 1024 块（4 MiB）。
- 搬移 `POST /blocks/move` 的保证：
  1. **占用前置条件**：目标区间落在源区间之外的 LBA 必须全部是空洞，否则返回 `409` 且状态不变；重叠区内已占用是允许的。
  2. **同一份快照**：占用判断与读取源数据基于同一事务、同一份卷状态（`BEGIN IMMEDIATE` 后读取源/目标两个区间的快照）。
  3. **搬移结果**：目标区间逐块保留搬移前源区间的内容与空洞；源区间在目标区间之外的部分全部腾空为空洞。
  4. **原子性**：整个搬移在单个 SQLite 事务内完成（含区段索引），失败回滚——内容和分配状态保持原样。任何区间读取只能看到搬移前或搬移后的完整状态。
  5. **`rewritten_blocks`**：只统计正文（payload）被真正物理重写到已存在目标行的块；仅通过改地址映射（`UPDATE lba`）完成搬移的块不计入。

### 重叠搬移的实现要点

搬移在事务内分阶段完成，全部依据事务开始时的快照分类，因此与方向（向前/向后）无关：

| 类别 | 判定（快照） | 动作 | 计入 rewritten？ |
| --- | --- | --- | --- |
| 重写 rewrite | 源 LBA 有行 **且** 目标 LBA 有行（只可能出现在重叠区） | `UPSERT` 写入源正文 | 是 |
| 映射搬移 relocation | 源 LBA 有行、目标 LBA 无行 | `UPDATE blocks SET lba=目标`（仅改地址） | 否 |
| 空洞随迁 hole | 源 LBA 无行 | 确保目标 LBA 为空洞（必要时删行） | 否 |
| 源区腾空 | 属于源但不属于目标的 LBA | 删行 | 否 |

relocation 的目标在快照中无行；事务内已证明该类 `(源,目标)` 互不冲突，因此不会触发主键冲突。
最后按同一快照重算源/目标两个区间的分配位图，并据此替换 `allocated_extents` 中对应区段；
不相邻的远距离搬移只触碰源、目标两段，代价与 `count` 相关，与两段间距无关。

## 2. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/volume/stats` | 卷容量、已分配/空洞块数 |
| GET | `/blocks/{lba}` | 读块，返回 `application/octet-stream`（4 KiB）；空洞返回 `404` |
| PUT | `/blocks/{lba}` | 写块，请求体必须恰好 4096 字节，否则 `422`（全零块同样分配） |
| DELETE | `/blocks/{lba}` | 释放块为空洞 |
| GET | `/ranges?start=&count=` | 查询区间内的已分配块、空洞（同时给出 LBA 列表与合并后的连续区段 extents） |
| GET | `/ranges?start=&count=&compact=true` | **精简模式**：只返回合并后的已分配区段与空洞区段，不含逐块 LBA 列表 |
| POST | `/blocks/move` | 搬移，请求体 `{"source":int,"destination":int,"count":int}` |

### 精简区段查询（`compact=true`）

备份程序在虚机停写后需要的是“要复制哪些区段、哪些是空洞”，逐块 LBA 列表既冗长又需要
枚举整个请求范围。`compact=true` 时 `/ranges` 只返回两个字段：

```json
{
  "allocated_extents": [{"start": 2, "end": 3}, {"start": 5, "end": 5}],
  "hole_extents": [{"start": 0, "end": 1}, {"start": 4, "end": 4}, {"start": 6, "end": 999999}]
}
```

- 区段边界都是**闭区间**的 LBA（`start <= end`），按地址升序；两列恰好把请求范围
  `[start, start+count)` 划分一次，不重不漏。
- **全零块仍算已分配**：只要写过一个全零块，它就在 `allocated_extents` 里。
- **不逐块读取、不枚举空洞**：已分配区段直接读 `allocated_extents`（极大连续区段表）：
  用 `end` 索引一次定位第一个进入请求范围的区段，再只按 `start` 走范围**内**的区段行。
  代价是 `O(log n + 范围内区段数)`——不随请求 `count` 增长，也不逐块读取已分配地址。
  空洞区段是已分配区段的补集，只由区段端点算出，同样不枚举空洞 LBA。
- **首次请求也不需要构建**：区段表在每次写入/释放/搬移的事务里增量维护；打开已有
  `blocks`-only 数据卷时在启动时一次性构建（一次性代价，见“交付说明”），之后请求只读
  区段表。
- **只看完整提交的分配状态**：查询走独立的只读连接（WAL 快照），只会看到最近一次成功
  提交后的状态。写入 / 释放 / 重叠搬移**提交后立即**反映新分布；搬移过程中不可见中间态；
  搬移失败回滚后仍返回原分布（区段表与 `blocks` 在同一事务内回滚）。
- **单块写入/释放不重扫整卷**：只改对应块行，并只重写与该 LBA 相邻的少数区段行（实测
  十亿块卷上随机单块写约 0.28 ms/次）。
- **旧请求不变**：省略 `compact`（或 `compact=false`）时响应与原来完全一致，字段不变；
  该模式仍按逐块列表返回。

搬移响应示例：

```json
{ "source": 0, "destination": 2, "moved_blocks": 4, "rewritten_blocks": 1 }
```

目标被占用时的 `409` 响应：

```json
{
  "error": "destination range is occupied outside the source range",
  "detail": { "occupied_lbas": [20], "allocated_extents": [{"start": 20, "end": 20}] }
}
```

交互式文档：服务启动后访问 `http://localhost:8000/docs`（Swagger UI）。

## 3. 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000，SQLite 文件在 ./data/volume.db
```

`docker-compose.yml` 用**绑定挂载** `./data:/data`，而不是命名卷，这样已有 SQLite 数据卷
可以直接挂进来：

```bash
# 假设 /srv/volume-data/ 目录里已有旧的 volume.db（同表结构 blocks(lba,data)）
VOLUME_DB_DIR=/srv/volume-data docker compose up --build

# 数据文件不叫 volume.db 时显式指定
VOLUME_DB_DIR=/srv/volume-data VOLUME_DB_PATH=/data/old.db docker compose up -d

# 已有卷比默认 1024 块大时，把 VOLUME_BLOCKS 调到不低于最高 LBA + 1
VOLUME_DB_DIR=/srv/volume-data VOLUME_BLOCKS=1048576 docker compose up -d
```

- 打开已有文件时服务会把日志模式切到 WAL（SQLite 自动迁移，原数据不动），并校验
  `VOLUME_BLOCKS` 不小于已有最高 LBA，否则启动直接报错，避免静默越界。
- 停止与清理：

```bash
docker compose down          # 保留 ./data
rm -rf ./data                # 删除本地数据（谨慎）
```

不使用 Docker 的本地启动方式：

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
VOLUME_DB_PATH=./data/volume.db .venv/bin/python -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 4. 可执行 API 示例

脚本会先清理 LBA 0..20（可重复执行），依次演示：写块（含全零块）、读空洞 404、区间查询、
**重叠搬移**、源区腾空验证、**目标被占用返回 409 且状态不变**、释放后重试成功、卷统计，
最后用**精简区段查询**演示长区间、全零块仍已分配、提交后新分布和回滚后原分布。

```bash
./scripts/api_examples.sh
# 或自定义地址：
BASE_URL=http://127.0.0.1:8000 ./scripts/api_examples.sh
```

> 示例中的 `count=100` 查询要求 `VOLUME_BLOCKS >= 100`；Compose 默认 1024，足够。

## 5. 测试

```bash
.venv/bin/pip install pytest httpx   # 仅测试需要
.venv/bin/python -m pytest -q
```

- `tests/test_storage.py`：块语义、全零块占用、区段合并、前后向重叠搬移、相同区间、映射链、
  目标占用拒绝、失败原子性、快照一致性。
- `tests/test_compact_ranges.py`：精简模式与旧格式 extents 逐项一致、只返回两个区段字段、
  全零块仍分配、写/释放/重叠搬移提交后立即变化、拒绝搬移后分布不变、事务未提交不可见与
  回滚后恢复原分布（含“搬移中途失败”注入）、查询计划不触达 `blocks` 表、区段表始终极大
  不相交、旧数据卷启动建索引、十亿块长区间不做逐块枚举、单块写/释放不重扫、已有数据卷
  的 `VOLUME_BLOCKS` 校验。
- `tests/test_api.py`：全部 HTTP 端点、状态码（404 空洞 / 409 占用 / 422 校验）、
  `compact=true/false` 与省略参数的响应形状与一致性。
- `tests/test_concurrency.py`：4 个搬移线程与 3 个读取线程并发，校验区间始终被
  “已分配 + 空洞”恰好划分一次、已分配块始终可读且长度为 4 KiB、全局分配总数不变。

## 6. 目录结构

```
app/
  main.py        # FastAPI 路由与请求模型
  storage.py     # SQLite 存储、区间查询、事务化搬移
tests/           # pytest 测试套件
scripts/
  api_examples.sh# 可执行端到端示例（curl）
Dockerfile
docker-compose.yml
requirements.txt
```

## 7. 交付说明：改动、验证与待完成

### 已实现

1. `GET /ranges` 新增 `compact` 布尔参数（`app/main.py`；`app/storage.py` 的 `range_extents`）。
   省略 / `false` 时原响应完全不变；`true` 时只返回 `allocated_extents` 与 `hole_extents`。
2. 新增 `allocated_extents` 极大连续区段表，和 `blocks` 在**同一个事务**里增量维护：写块、
   释放、搬移都会同步更新相邻区段（`_set_region_extents`），回滚时两者一起回滚。
3. 精简查询只读区段表：`end` 索引定位第一个相交区段，再按 `start` 走范围内区段；空洞
   区段由已分配区段在请求范围内的补集算出，**不逐块读取、不枚举空洞**，首次请求也不
   需要构建任何东西。
4. 查询与写入拆成两条 SQLite 连接：只读连接只观察 WAL 已提交快照，保证“搬移提交后立即
   可见、回滚后原分布、不可见半完成状态”；查询不阻塞搬移。
5. 打开已有数据卷：自动切 WAL；若只有 `blocks` 表则**启动时一次性**构建区段表；并校验
   `VOLUME_BLOCKS` 覆盖已有最高 LBA，否则启动报错。
6. `docker-compose.yml` 改为 `./data` 绑定挂载并参数化 `VOLUME_DB_DIR` / `VOLUME_DB_PATH`
   / `VOLUME_BLOCKS`，可直接挂载已有数据目录。
7. `scripts/api_examples.sh` 增加精简查询示例：长区间、全零块仍分配、提交后新分布、
   409 回滚后原分布。
8. 新增 `tests/test_compact_ranges.py`，并扩充 `tests/test_api.py` 的精简模式用例。

### 验证方式（本次实际执行）

- `pytest -q`：**45 passed**（原 26 个 + 新增 19 个）。
- 随机化差分：3000 次随机写/释放/搬移后，每步校验区段表“极大、不相交、与 `blocks`
  完全一致”，并抽样比对精简结果与逐块朴素算法（通过）。
- 长区段实测（十亿块卷、经 uvicorn HTTP，前端 50 万块连续已分配）：
  - `compact=true&count=10^9`：**134 字节、~6 ms**；
  - `compact=true&count=500000`（整段密集）：**66 字节、~1.6 ms**；
  - 旧格式 `count=100000`（同密集区）：**589 KB、~194 ms**。
  - `EXPLAIN QUERY PLAN` 用例断言精简查询计划**不触达 `blocks` 表**。
- 单块写入/释放不重扫：1000 组写+释放 261 ms（约 0.26 ms/组）。
- 搬移提交与回滚：API 实测（示例脚本步骤 16/17）与测试用例注入“搬移中途异常 + ROLLBACK”，
  精简分布分别立即更新 / 完整保持。
- 远距不相邻搬移（跨 9,000,000 块空隙搬 1000 块）：4.8 ms（只触碰源、目标两段）。
- 已有卷挂载：手工构造旧格式 `blocks(lba,data)` 数据库再重开，区段表构建、读写与精简查询
  均正确，`journal_mode` 自动变为 `wal`。

### 已知限制与待完成

- **首次打开旧卷的一次性索引构建**：只有 `blocks` 的已有卷在首次启动时要用一条
  `GROUP BY` 扫描建区段表（实测 200 万已分配块约 1.9 s）；之后所有请求只读区段表。
  构建在启动路径上完成，服务就绪前不会有第一次请求撞上它；但大卷启动会变慢，如需可
  改为后台构建 + 就绪标志（未做）。
- **区段表未做独立完整性修复工具**：正常运行由事务保证一致；若有人绕过服务直接改
  `blocks` 表，区段表会失配。可增加 `--rebuild-extents` 维护命令（未做）。
- **未在真实 Docker 环境运行**：当前环境无 Docker，`docker compose up --build` 未实际执行；
  Compose 文件已做 YAML 解析校验，服务用本地 uvicorn 完整跑通示例脚本。
- **未做跨进程并发压测**：只读连接在单进程内共享并加锁串行化；多 worker（uvicorn
  `--workers > 1`）未验证，当前部署为单 worker。多 worker 下每个进程各自打开连接，
  写锁仍由 SQLite 串行化，但区段表更新依赖同一写事务，理论安全、未实测。

