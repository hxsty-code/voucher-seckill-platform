package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
// import org.springframework.aop.framework.AopContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.event.EventListener;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.hmdp.utils.RedisConstants.SECKILL_ORDER_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@Slf4j
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private RedisIdWorker redisIdWorker;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private RedissonClient redissonClient;

    // 队列名 / 消费组名 / 消费者名：只定义一次，避免多处硬编码写错
    private static final String STREAM_ORDERS_KEY = "stream.orders";
    private static final String CONSUMER_GROUP   = "g1";
    private static final String CONSUMER_NAME    = "c1";
    // 补偿机制里单条消息的最大重试次数，超过就放弃，避免堵死整个消费线程
    private static final int MAX_RETRY = 3;
    // 死信队列：处理不了的消息原样转存到这里，供人工排查/重放
    private static final String STREAM_ORDERS_DLQ_KEY = "stream.orders.dlq";
    // 死信最多保留多少条，防止它自己无限变长
    private static final int DLQ_MAX_SIZE = 1000;
    // 每次拉取消息 batchSize 条，批量处理
    private static final int CLAIM_BATCH = 100;

    // 创建脚本对象
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;
    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();   // 创建脚本对象
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));   // 设置脚本路径
        SECKILL_SCRIPT.setResultType(Long.class);   // 设置脚本返回值类型
    }

    // 创建异步处理线程池
    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();

    /**
     * 初始化
     * @PostConstruct：在类初始化完成后执行
     * 创建订单时，先创建消费组，确保订单创建时消费组已经存在
     */
    @PostConstruct
    private void init() {
        try {
            // 创建消费组 xgroup create stream.orders g1 0 mkstream
            // 用 RedisStreamCommands 的 xGroupCreate，第 4 个参数 true 就是 MKSTREAM
            stringRedisTemplate.execute((RedisCallback<String>) c -> c.xGroupCreate(
                    STREAM_ORDERS_KEY.getBytes(StandardCharsets.UTF_8),
                    CONSUMER_GROUP, ReadOffset.from("0"), true));
            log.warn("消费组 " + CONSUMER_GROUP + " 创建成功");
        } catch (Exception e) {
            if (isBusyGroup(e)) {
                log.warn("消费组 " + CONSUMER_GROUP + " 已存在，跳过创建");
            } else {
                // 建组失败就让它启动失败，不能带着坏掉的消费端继续跑
                throw new IllegalStateException("消费组创建失败，终止启动", e);
            }
        }
        // 注意：这里不再启动消费线程。
        // @PostConstruct 的时机是"这个 bean 初始化完"，不是"容器起完"。
        // 在这里 submit 会让消费线程在数据源 / 事务管理器就绪之前就跑起来，
        // 一条本来能成功的消息可能因为"环境没就绪"失败 3 次后被扔进死信。
        // 启动动作已挪到 onReady()（容器就绪后才执行）。
    }

    /**
     * 容器完全就绪后才启动消费线程。
     * ApplicationReadyEvent 是 Spring Boot 保证"容器已 refresh 完成、所有单例已初始化、内嵌容器已启动"之后才发的事件，
     * 比 @PostConstruct 更符合"消费者开始干活"的语义。
     */
    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler());
        log.warn("订单消费线程已启动");
    }

    // 判断是否只是"组已存在"（BUSYGROUP），而不是真的创建失败
    private static boolean isBusyGroup(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains("BUSYGROUP")) {
                return true;
            }
        }
        return false;
    }

    // 创建线程任务
    private class VoucherOrderHandler implements Runnable {

        @Override
        public void run() {
            // 开机先查账：把上次进程崩溃时"已投递但未 ACK"的消息补回来
            try {
                // ① 先把别人名下的孤儿认领回来
                claimOrphanPending();
                // ② 再处理现在挂在自己名下的
                int count = handlePendingList();
                if (count > 0){
                    log.warn("启动补偿处理了 " + count + " 条 pending 消息");
                }
            } catch (Exception e) {
                // 兜一层：run() 里抛出未捕获异常，这个消费线程会直接死掉，且不会自动重启
                log.error("启动补偿异常", e);
            }

            while (true) {
                try {
                    // 1、获取消息队列中的订单信息 xreadgroup group g1 c1 count 1 block 2000 streams stream.orders >
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from(CONSUMER_GROUP, CONSUMER_NAME),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(STREAM_ORDERS_KEY, ReadOffset.lastConsumed())
                    );
                    // 2、判断消息获取是否成功
                    if (list == null || list.isEmpty()) {
                        // 如果获取失败，说明没有消息，继续循环
                        continue;
                    }
                    // 3、解析消息中的订单信息
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    // 4、如果获取成功，创建订单
                    handleVoucherOrder(voucherOrder);
                    // 5、ACK确认 XACK stream.orders g1 id
                    stringRedisTemplate.opsForStream().acknowledge(STREAM_ORDERS_KEY, CONSUMER_GROUP, record.getId());
                } catch (Exception e) {
                    log.error("订单处理异常", e);
                    handlePendingList();
                }
            }
        }

        /**
         * 开机接管孤儿 pending：把挂在"别的消费者名下"的消息 XCLAIM 到自己名下。
         * 不这么做的话，只要消费者名变过（改名 / 多实例 / 换 hostname），
         * 旧名字下的未 ACK 消息就再也没人处理，XPENDING 里躺着但日志上毫无异常。
         */
        private int claimOrphanPending() {
            // 1、先看全组概览：谁名下挂着多少条
            // xpending stream.orders g1
            PendingMessagesSummary summary =
                    stringRedisTemplate.opsForStream().pending(STREAM_ORDERS_KEY, CONSUMER_GROUP);
            // 巡检日志放前面：不管有没有孤儿都打，否则"没调用"和"没孤儿"在日志上分不清
            int total = (summary == null) ? 0 : (int) summary.getTotalPendingMessages();
            // summary.getPendingMessagesPerConsumer() 是一个 Map<String, Long>，表示每个消费者名下挂了多少条消息
            log.warn("pending 巡检：总数 " + total + "，分布 "
                    + (summary == null ? "{}" : summary.getPendingMessagesPerConsumer()));
            if (total == 0) {
                return 0;
            }

            // 2、逐个"不是自己"的消费者，分批把它名下的消息抢过来
            int claimed = 0;    // 记录抢到的消息数量
            for (String other : summary.getPendingMessagesPerConsumer().keySet()) {    // 遍历每个消费者名
                if (CONSUMER_NAME.equals(other)) {
                    continue;
                }
                while (true) {
                    // 2.1 只捞这个消费者名下的明细（最多 CLAIM_BATCH 条）
                    // xpending stream.orders g1 - + 100 other
                    PendingMessages page = stringRedisTemplate.opsForStream().pending(
                            STREAM_ORDERS_KEY,
                            Consumer.from(CONSUMER_GROUP, other),
                            Range.unbounded(),  // 从头到尾，范围全开
                            CLAIM_BATCH);       // 每次最多捞 CLAIM_BATCH 条
                    if (page == null || page.isEmpty()) {
                        break;
                    }
                    RecordId[] ids = page.stream()
                            .map(PendingMessage::getId)
                            .toArray(RecordId[]::new);

                    // 2.2 抢消息：XCLAIM stream.orders g1 c1 0 id1 id2 ...
                    // minIdleTime 给 ZERO：不管空闲多久都抢（取舍见最后一段）
                    Long n = stringRedisTemplate.execute((RedisCallback<Long>) c ->
                            (long) c.xClaim(STREAM_ORDERS_KEY.getBytes(StandardCharsets.UTF_8),
                                    CONSUMER_GROUP, CONSUMER_NAME, Duration.ZERO, ids).size());

                    // 抢到的消息数量
                    claimed += (n == null ? 0 : n.intValue());
                    if (n == null || n == 0) {
                        break;   // 抢不动就退出，别死循环
                    }
                }
            }
            log.warn("接管孤儿 pending " + claimed + " 条");
            return claimed;
        }

        /**
         * 处理pending-list中的订单
         */
        private int handlePendingList() {
            // 记录处理的订单数量
            int count = 0;
            // 记录本轮每条消息失败了几次：消息ID -> 失败次数（进程重启归零，够用）
            Map<String, Integer> retryMap = new HashMap<>();

            while (true) {
                // 记录当前处理的消息
                MapRecord<String, Object, Object> record = null;
                try {
                    // 1、获取pending-list中的订单信息 xreadgroup group g1 c1 count 1 streams stream.orders 0
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from(CONSUMER_GROUP, CONSUMER_NAME),
                            StreamReadOptions.empty().count(1),
                            StreamOffset.create(STREAM_ORDERS_KEY, ReadOffset.from("0"))
                    );
                    // 2、判断消息获取是否成功
                    if (list == null || list.isEmpty()) {
                        // 如果获取失败，说明pending-list没有异常消息，结束循环
                        break;
                    }
                    // 3、解析消息中的订单信息
                    record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                    // 4、如果获取成功，创建订单
                    handleVoucherOrder(voucherOrder);
                    // 5、ACK确认 XACK stream.orders g1 id
                    stringRedisTemplate.opsForStream().acknowledge(STREAM_ORDERS_KEY, CONSUMER_GROUP, record.getId());
                    // 6、成功了就把它的失败计数清零
                    retryMap.remove(record.getId().getValue());
                    // 7、处理订单数量加一
                    count++;
                } catch (Exception e) {
                    // 获取消息ID，如果记录不存在则返回 null
                    String id = (record == null) ? null : record.getId().getValue();
                    // 获取失败次数，如果ID不存在则返回0，存在则对 id 对应的计数进行加 1 操作（失败次数加一）
                    int times = (id == null) ? 0 : retryMap.merge(id, 1, Integer::sum);

                    // 先打异常栈：即使这条消息随后被放弃，也要留下现场（放弃那次最需要看栈）
                    log.error("处理pending-list异常，第 " + times + " 次失败", e);

                    // 如果失败次数达到上限，则转入死信队列
                    if (times >= MAX_RETRY) {
                        try {
                            // ① 先把消息原样写进死信队列（附上失败次数与原因）
                            Map<String, String> dlqMap = new LinkedHashMap<>(); // 创建一个LinkedHashMap来存储消息数据，确保顺序
                            record.getValue().forEach((k, v) ->
                                    dlqMap.put(String.valueOf(k), String.valueOf(v)));
                            dlqMap.put("_srcId", id);
                            dlqMap.put("_retry", String.valueOf(times));
                            String reason = String.valueOf(e.getMessage());
                            dlqMap.put("_reason", reason.length() > 200 ? reason.substring(0, 200) : reason);
                            dlqMap.put("_time", String.valueOf(System.currentTimeMillis()));
                            // xadd stream.orders.dlq * dlqMap
                            stringRedisTemplate.opsForStream().add(
                                    StreamRecords.newRecord().in(STREAM_ORDERS_DLQ_KEY).ofStrings(dlqMap));

                            // ② 死信写成功之后，才允许签收原消息（顺序不能反）
                            stringRedisTemplate.opsForStream()
                                    .acknowledge(STREAM_ORDERS_KEY, CONSUMER_GROUP, id);

                            // ③ 死信队列也要限长，否则它自己会无限长
                            stringRedisTemplate.opsForStream().trim(STREAM_ORDERS_DLQ_KEY, DLQ_MAX_SIZE);

                            retryMap.remove(id);
                            log.error("消息 " + id + " 连续失败 " + times + " 次，已转入死信 " + STREAM_ORDERS_DLQ_KEY);
                        } catch (Exception dlqEx) {
                            // 写死信失败：绝不 ACK，把消息留在 pending 里，下次启动再试
                            log.error("消息 " + id + " 转入死信失败，保留在 pending 中待下次重试", dlqEx);
                            try {
                                Thread.sleep(20);   // 避免紧循环空转
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                return count;
                            }
                        }
                        continue;   // 不 sleep，立刻处理下一条
                    }

                    // 失败的消息因未ACK会立即被再次读出，休眠片刻避免空转占用CPU
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt(); // 恢复中断标记，不吞掉中断信号
                        return count;                       // 返回已处理的消息数量
                    }
                }
            }
            return count;
        }
    }

    // 处理订单（一人一单，通过Redisson实现分布式锁）
    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        // 加锁保证一人一单：粒度必须是"这个用户买这张券"，不能只是"这个用户"
        // 否则同一用户抢 A 券再抢 B 券会互相排队，失败的那条还会被当成异常丢进重试/死信
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        // 创建锁对象
        RLock lock = redissonClient.getLock("lock:order:" + userId + ":" + voucherId);
        // 尝试获取锁
        boolean isLock = lock.tryLock();
        // 判断是否获取成功
        if (!isLock) {
            throw new IllegalStateException("获取锁失败，稍后重试: userId=" + userId);
        }
        try {
            //注意：由于是spring的事务是放在threadLocal中，此时的是多线程，事务会失效
            proxy.createVoucherOrder(voucherOrder);
        }finally {
            // 释放锁
            lock.unlock();
        }
    }

    // 创建事务代理对象（自身代理）：Spring 注入的是织入了事务的代理对象，启动时就可用，不再依赖"请求先来过"
    // @Lazy：注入一个延迟解析的占位代理，第一次调用方法时才去容器里取真正的（织入了事务的）代理
    @Autowired
    @Lazy
    private IVoucherOrderService proxy;

    /**
     * 秒杀优惠券（入口方法：前置校验 + 加锁 + 调代理）
     * @param voucherId
     * @return
     */
    @Override
    public Result seckillVoucher(Long voucherId) {
        // 获取用户
        Long userId = UserHolder.getUser().getId();
        // 获取订单id
        long orderId = redisIdWorker.nextId("order");
//        // 获取代理对象（事务）：必须在执行lua之前完成——lua中会将订单入队，消费线程可能立即取走并读取proxy
//        proxy = (IVoucherOrderService) AopContext.currentProxy();     @Lazy 完成了代理对象的创建
        // 1、执行lua脚本
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        // 2、判断结果是否为0
        int r = result.intValue();
        if(r != 0){
            // 2.1 不为0，表示没有购买资格
            return Result.fail(r == 1 ? "库存不足" : "请勿重复下单");
        }
        // 3、返回订单id
        return Result.ok(orderId);
    }
//    @Override
//    public Result seckillVoucher(Long voucherId) {
//        // 1、查询优惠券信息
//        SeckillVoucher seckillVoucher = seckillVoucherService.getById(voucherId);
//
//        // 2、判断优惠券是否可用
//        LocalDateTime now = LocalDateTime.now();
//        if (now.isBefore(seckillVoucher.getBeginTime()) || now.isAfter(seckillVoucher.getEndTime())) {
//            return Result.fail("优惠券不可用！");
//        }
//
//        // 3、判断优惠券库存是否充足
//        if (seckillVoucher.getStock() <= 0) {
//            return Result.fail("优惠券库存不足！");
//        }
//
//        // 4、加锁保证一人一单
//        Long userId = UserHolder.getUser().getId();
//        // 4.1 创建锁对象
//        // SimpleRedisLock lock = new SimpleRedisLock("order:" + userId, stringRedisTemplate);
//        RLock lock = redissonClient.getLock("lock:order:" + userId);
//        // 4.2 尝试获取锁
//        boolean isLock = lock.tryLock();
//        // 4.3 判断是否获取成功
//        if(!isLock){
//            return Result.fail("请勿重复下单！");
//        }
//        try {
//            // 5、获取代理对象（事务）
//            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
//            return proxy.createVoucherOrder(voucherId);
//        } catch (IllegalStateException e) {
//            throw new RuntimeException(e);
//        } finally {
//            // 6、释放锁
//            lock.unlock();
//        }
//    }

    /**
     * 创建订单（一人一单 + 扣库存 + 下单，事务范围）
     * 必须通过代理对象调用（self 注入的 proxy 字段）
     *
     * @param voucherOrder
     */
    @Override
    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        // 一人一单：查询订单（依赖一人一单约束，最多一条）
        VoucherOrder exist = query()
                .eq("user_id", userId)
                .eq("voucher_id", voucherId)
                .one();

        if (exist != null) {
            handleDuplicateOrder(exist, voucherOrder);
            return;
        }

        // 扣减库存（乐观锁解决超卖）
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId).gt("stock", 0)
                .update();
        if (!success) {
            // Redis 与 DB 库存不同步：先回补，再抛异常让消息进入重试/死信链，留下现场
            log.error("数据库库存不足，回补 Redis 预扣：voucherId=" + voucherId + "，userId=" + userId);
            rollbackSeckill(voucherId, userId);
            throw new IllegalStateException("数据库库存不足，voucherId=" + voucherId);
        }

        // 创建订单：数据库唯一索引 uk_user_voucher 是"一人一单"的最后一道兜底
        try {
            save(voucherOrder);
        } catch (DuplicateKeyException e) {
            // 查重和插入之间被别人抢先插了一条（并发/重投）才会走到这里
            // ① 先把本事务刚扣掉的库存补回来，否则会变成"库存少卖、订单没有"
            seckillVoucherService.update()
                    .setSql("stock = stock + 1")
                    .eq("voucher_id", voucherId)
                    .update();
            // ② 再按"是不是同一条消息"决定要不要退 Redis 预扣
            handleDuplicateOrder(
                    query().eq("user_id", userId).eq("voucher_id", voucherId).one(),
                    voucherOrder);
        }
    }

    /**
     * 订单已经存在时的收尾分支：
     * 同一条消息重复投递（上次其实成功了，只是 ACK 丢了）→ 幂等跳过，绝不回补库存；
     * DB 里是更早的历史订单 → 本次 Redis 预扣是白扣的，必须回补
     */
    private void handleDuplicateOrder(VoucherOrder exist, VoucherOrder current) {
        Long userId = current.getUserId();
        Long voucherId = current.getVoucherId();
        if (exist != null && exist.getId().equals(current.getId())) {
            log.warn("订单 " + current.getId() + " 重复消费，幂等跳过");
            return;
        }
        log.error("用户 " + userId + " 已购买过优惠券 " + voucherId + "，回补 Redis 预扣");
        rollbackSeckill(voucherId, userId);
    }

    /**
     * 回补 Redis 的预扣（幂等）：以 SREM 是否真正删除为门闩，
     * 只有删掉了才 INCRBY，避免消息重投时把库存加多次
     */
    private void rollbackSeckill(Long voucherId, Long userId) {
        Long removed = stringRedisTemplate.opsForSet()
                .remove(SECKILL_ORDER_KEY + voucherId, userId.toString());
        if (removed != null && removed > 0) {
            stringRedisTemplate.opsForValue().increment(SECKILL_STOCK_KEY + voucherId, 1);
        }
    }
}
