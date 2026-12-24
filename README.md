# 到店消费券交易平台（hm-dianping 二次开发）

Spring Boot + MySQL + Redis 实现的到店消费券交易平台。在开源教学项目基础上**重做秒杀链路**、补齐消费端可靠性与一致性兜底，并用 JMeter 做了压测调优与正确性对账，开启 AOF 验证了持久化恢复。

## 技术栈

- Java 8 / Spring Boot 2.3 / MyBatis-Plus
- MySQL 8 / Redis 6.2（Lettuce + Redisson）/ Lua
- Spring Mail（邮箱验证码登录）
- JMeter 5.6.3

## 功能

- 邮箱验证码登录：登录态存 Redis Hash `login:token:{token}`，拦截器自动续期
- 商铺缓存：缓存穿透 / 击穿 / 雪崩、逻辑过期
- **优惠券秒杀：Lua 原子预扣减 + Redis Stream 异步下单 + 一人一单**
- 探店笔记 / 点赞 / 关注 / Feed 流
- 附近商户（GEO）、签到（BitMap）、UV 统计（HyperLogLog）

## 秒杀链路（核心改造）

```text
POST /voucher-order/seckill/{voucherId}
        │  userId ← 登录态（authorization → Redis Hash login:token:{token}）
        ▼
① 请求线程  RedisIdWorker.nextId("order") → orderId
   EVAL seckill.lua（Redis 单线程原子执行）：
      ├─ 校验库存 ≥ 1             seckill:stock:{voucherId}
      ├─ 校验一人一单（SISMEMBER） seckill:order:{voucherId}
      ├─ 预扣库存、SADD 用户
      └─ XADD stream.orders {userId, voucherId, id=orderId}
   返回：0 成功 / 1 库存不足 / 2 重复下单
   成功直接返回 orderId —— 「抢到名额」，不等待建单

② 消费线程  XREADGROUP stream.orders g1 c1 …
      → Redisson 锁 lock:order:{userId}:{voucherId}
      → @Transactional 代理 createVoucherOrder：
           查重 → 乐观锁扣 DB 库存（stock > 0）→ 插入订单
      → XACK
```

### 可靠性 / 一致性改造

| 问题 | 做法 |
| --- | --- |
| 进程崩溃后，已投递未 ACK 的消息滞留 PEL，用户持 orderId 永远查不到订单 | 启动时 `XCLAIM` 接管孤儿 PEL，`XREADGROUP ... 0` 回溯重放 |
| 冷启动时 `stream.orders` 尚不存在，`XGROUP CREATE` 报错 → 消费端空转（接口 200 但订单不落库） | `@PostConstruct` 以 `MKSTREAM` 建消费组；`BUSYGROUP` 视为已存在；其他失败 fail-fast |
| 消费失败无限重试会堵死消费线程 | 重试上限 3 次转死信 `stream.orders.dlq`；**死信写入成功才 ACK 原消息**；死信限长 1000 |
| `@PostConstruct` 时启动消费线程过早 | 挪到 `ApplicationReadyEvent` |
| 容器启动早期拿到未经过 AOP 包装的 Bean，`@Transactional` 静默失效 | `@Lazy` 自注入代理对象 |
| 抢锁失败分支仍 ACK → 消息被静默确认丢失 | 抢锁失败抛异常（留在 PEL 重试），不再 ACK |
| 锁 key 只有 userId，同一用户抢不同券会误互斥 | key 改为 `lock:order:{userId}:{voucherId}` |
| 重复投递/并发下「一人两单」没有最后一道兜底 | `tb_voucher_order (user_id, voucher_id)` 加唯一索引，捕获 `DuplicateKeyException` 作幂等兜底 |
| 重复消费时回补 Redis 预扣可能把库存加多次 | `rollbackSeckill` 以 SREM 是否真正删除为门闩，幂等回补 |

主要代码：`src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`、`src/main/resources/seckill.lua`

## 压测（2026-12-24）

**环境**：JMeter 5.6.3 与应用同机（本机笔记本）；MySQL 本机；Redis 在虚拟机；测试券库存 200；1000 个测试用户每人 1 次；1000 线程 / ramp-up 1s / loop 1。

| 指标 | 调参前 | 调参后 |
| --- | --- | --- |
| 请求数 | 1000 | 1000 |
| HTTP 200 | 143 | 1000 |
| Connection refused | 857（85.7%） | 0 |
| 平均响应 | 291ms（含被拒样本） | 8 ms |
| P99 | 629ms（含被拒样本） | 38 ms |
| 吞吐量 | 1492.5/s（含失败，失真） | 993 req/s |

调参：`server.tomcat.threads.max` 200 → 500，`accept-count` 100 → 1000，`max-connections` 10000；`spring.redis.lettuce.pool.max-active` 10 → 200（`max-idle` 50、`min-idle` 10）。

**正确性对账**（压后 DB / Redis 实查）：

- `tb_voucher_order` voucher_id=14：**200 条 / 200 个不同 user / 0 重复**
- `tb_seckill_voucher.stock` = 0；Redis `seckill:stock:14` = 0
- Redis `seckill:order:14` 200 人，与 DB 的 200 个 user_id 完全一致
- `XLEN stream.orders` 549 → 749（+200）；`XPENDING stream.orders g1` = 0

→ **超卖 0、一人多单 0、丢单 0，200 张库存精确售罄。**

完整记录见 [`bench/压测记录-2026-12-24.md`](bench/压测记录-2026-12-24.md)，测试计划 [`bench/seckill-1000.jmx`](bench/seckill-1000.jmx)。

### 两个瓶颈

1. **入口**：Tomcat 默认 `accept-count=100`、`threads.max=200`。1000 个连接 1 秒内涌入 → 队列溢出 → Windows 回 RST → `Connection refused`（85.7% 的请求连 TCP 都没建立，不是秒杀代码的问题）。
2. **Redis 连接池**：`lettuce.pool.max-active=10`。进入的请求每个要 3 次 Redis 往返（HGETALL + EXPIRE + EVAL），线程排队等连接 → 延迟被拉到几百 ms。

> 口径说明：这是**同机压测、1000 线程 × 1 次（ramp-up 1s）的瞬时结果**，不等于可持续吞吐；JMeter 的「异常 0%」只代表 HTTP 层（库存不足也是 200），业务正确性要以 DB 对账为准。

## 持久化（AOF）

- `appendonly yes`、`appendfsync everysec`、`aof-use-rdb-preamble yes`
- **`dir` 必须写绝对路径**：`dir ./` 会跟着启动 redis-server 时的 cwd 变（踩过：从 /root 启动 → 读到空 AOF → `DBSIZE 0`；改回 `dir /` 后数据恢复）
- `kill -9` 实验：`SET aof:kept 1` → `kill -9` → 重启 → `GET aof:kept` = `"1"`；`SCARD seckill:order:14` = 200、`XLEN stream.orders` = 749 都在；`aof_current_size` 99252 → 99309（+57 字节 = 那条 SET）
- 边界：everysec 最坏丢约 1 秒（断电场景）；持久化 ≠ 高可用

## 运行

1. MySQL：建库 `hmdp`，执行 `src/main/resources/db/hmdp.sql`、`email_login.sql`
2. Redis 6.x：在 `src/main/resources/application.yaml` 改 `spring.redis.host`；可选开启 AOF（见上）
3. 环境变量：`MYSQL_PASSWORD`、`REDIS_PASSWORD`、`MAIL_USERNAME`、`MAIL_PASSWORD`（QQ 邮箱授权码）
4. 启动 `HmDianPingApplication`，端口 8081
5. 前端独立仓库：[hmdp-front](https://github.com/hxsty-code/hmdp-front)

### 复现压测

1. 运行 `src/test/java/com/hmdp/BenchDataTest#prepareSeckillUsers`：造 1000 个测试用户 + 写 Redis 登录态 + 生成 `bench-users.csv`
2. 调 `POST /voucher/seckill` 建一张库存 200 的秒杀券，记下 voucherId（记录里用的是 14）
3. 按你的环境改 `bench/seckill-1000.jmx` 里的 voucherId / CSV 路径
4. 清空聚合报告 → 重置数据 → 运行：`jmeter -n -t bench/seckill-1000.jmx -l bench/result.jtl`

## 已知限制

- 单机部署；限流、可观测、多实例完整验证尚未做
- 死信队列只落存，未做自动重放
- 秒杀券库存预写在 Redis（建券时写入），DB 与 Redis 库存可能不一致（有回补逻辑）
