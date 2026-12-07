-- =============================================================
-- 2026-12-07  一人一单的最后一道兜底：tb_voucher_order 加唯一索引
-- =============================================================
-- 为什么需要：
--   Redis 里的 seckill:order:{voucherId} 集合只能挡住"正常请求路径"。
--   消息重投、消费端并发、冷启动重放、Redis 数据被清过这几种情况下，
--   代码里的"先查再插"仍然可能写出两条订单 —— 数据库唯一索引是唯一不会失效的兜底。
--   代码侧已配合：捕获 DuplicateKeyException 当"已下单/幂等"处理，不再抛异常。

-- 步骤 1：先查有没有重复数据（有结果的话先人工清理，否则 ALTER 会失败）
SELECT user_id, voucher_id, COUNT(*) AS cnt
FROM tb_voucher_order
GROUP BY user_id, voucher_id
HAVING cnt > 1;

-- 步骤 2：没有重复数据再执行加索引
ALTER TABLE `tb_voucher_order`
    ADD UNIQUE KEY `uk_user_voucher` (`user_id`, `voucher_id`) USING BTREE;

-- 步骤 3：确认
SHOW INDEX FROM `tb_voucher_order`;

-- 回滚（需要时）：
-- ALTER TABLE `tb_voucher_order` DROP INDEX `uk_user_voucher`;
