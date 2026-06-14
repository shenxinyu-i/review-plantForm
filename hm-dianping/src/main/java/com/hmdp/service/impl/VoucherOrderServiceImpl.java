package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.springframework.data.redis.connection.stream.Consumer;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RedissonClient redissonClient;

    /**
     * 自注入 Spring 代理：异步线程里不能用 AopContext.currentProxy()，否则事务方法不会执行。
     */
    @Resource
    @Lazy
    private IVoucherOrderService voucherOrderSelf;

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }


    private ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();

    private static final String STREAM_KEY = "stream.orders";
    private static final String STREAM_GROUP = "g1";

    @PostConstruct
    private void init() {
        // XREADGROUP 前必须先创建消费者组，否则读不到消息（只会抛异常）
        try {
            stringRedisTemplate.opsForStream().createGroup(STREAM_KEY, ReadOffset.from("0"), STREAM_GROUP);
            log.info("Redis Stream 消费者组已创建: {} / {}", STREAM_KEY, STREAM_GROUP);
        } catch (Exception e) {
            // 组已存在时会报错，可忽略
            log.debug("Redis Stream 消费者组可能已存在: {}", e.getMessage());
        }
        SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler());
    }

    /** Stream 里字段都是字符串，手动转成 Long，避免 BeanUtil 填不进实体导致落库失败 */
    private static VoucherOrder parseVoucherOrderFromStream(Map<Object, Object> values) {
        VoucherOrder o = new VoucherOrder();
        Object uid = values.get("userId");
        Object vid = values.get("voucherId");
        Object oid = values.get("id");
        if (uid != null) {
            o.setUserId(Long.valueOf(uid.toString()));
        }
        if (vid != null) {
            o.setVoucherId(Long.valueOf(vid.toString()));
        }
        if (oid != null) {
            o.setId(Long.valueOf(oid.toString()));
        }
        return o;
    }

    private class VoucherOrderHandler implements Runnable {
        @Override
        public void run() {
            while (true) {
                try {
                    //1.获取消息队列中的订单消息XREADGROUP GROUP g1,c1 COUNT 1 block 2000 Streams streams.order
                    // 1. 获取消息队列中的订单消息
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from(STREAM_GROUP, "c1"),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(STREAM_KEY, ReadOffset.lastConsumed())
                    );

                    //2.判断消息获取是否成功
                    if(list==null||list.isEmpty())
                    {//2.1如果获取失败，说明没有消息，执行下一次循环
                        continue;
                    }

                    //解析消息中得订单信息
                    MapRecord<String,Object,Object>record=list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = parseVoucherOrderFromStream(values);
                    //3.如果获取成功，可以下单
                    handleVoucherOrder(voucherOrder);
                    //4.ACK确认 SACK stream.orders g1 id
                    stringRedisTemplate.opsForStream().acknowledge(STREAM_KEY, STREAM_GROUP, record.getId());

                    //2.创建订单

                } catch (Exception e) {
                    log.error("处理订单异常", e);
                    handlePendingList();
                }
            }
        }

        private void handlePendingList() {
            while (true) {
                try {
                    List<MapRecord<String, Object, Object>> list = stringRedisTemplate.opsForStream().read(
                            Consumer.from(STREAM_GROUP, "c1"),
                            StreamReadOptions.empty().count(1),
                            StreamOffset.create(STREAM_KEY, ReadOffset.from("0"))
                    );

                    if (list == null || list.isEmpty()) {
                        break;
                    }

                    // ... 处理消息
                    MapRecord<String, Object, Object> record = list.get(0);
                    Map<Object, Object> values = record.getValue();
                    VoucherOrder voucherOrder = parseVoucherOrderFromStream(values);
                    handleVoucherOrder(voucherOrder);
                    stringRedisTemplate.opsForStream().acknowledge(STREAM_KEY, STREAM_GROUP, record.getId());

                } catch (Exception e) {
                    log.error("处理pending-list订单异常", e);
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException interruptedException) {
                        interruptedException.printStackTrace();
                    }
                }
            }
        }
    }
//    private BlockingQueue<VoucherOrder> orderTasks = new ArrayBlockingQueue<>(1024 * 1024);
//    private class VoucherOrderHandler implements Runnable {
//
//        @Override
//        public void run() {
//            while (true) {
//                try {
//                    //1.获取队列中的订单信息
//                    VoucherOrder voucherOrder = orderTasks.take();
//                    //2.创建订单
//                    handleVoucherOrder(voucherOrder);  // 修复：添加分号
//                } catch (Exception e) {
//                    log.error("处理订单异常", e);
//                }
//            }
//        }
//    }

    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        //创建锁对象
        RLock lock = redissonClient.getLock("lock:order:" + userId);

        //获取锁
        boolean isLock = false;
        try {
            isLock = lock.tryLock();
            if (!isLock) {
                //获取锁失败，返回错误或重试
                log.error("不允许重复下单");
                return;
            }
            // 必须通过 Spring 注入的代理调用，@Transactional 才会生效（异步线程不能用 AopContext.currentProxy）
            voucherOrderSelf.createVoucherOrder(voucherOrder);
        } catch (Exception e) {
            log.error("处理订单异常", e);
        } finally {
            if (isLock) {
                //释放锁
                lock.unlock();
            }
        }
    }
    @Override
    public Result seckillVoucher(Long voucherId) {
        //获取用户
        Long userId = UserHolder.getUser().getId();
        //获取订单id
        long orderId = redisIdWorker.nextId("order");
        //执行lua脚本
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(),
                userId.toString(),String.valueOf(orderId)
        );
        //判断结果是否为0
        int r = result.intValue();
        if (r != 0) {
            //2.1不为0，没有购买资格
            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
        }

//        //2.2为零，有购买资格，把下单信息保存到阻塞队列
//        VoucherOrder voucherOrder = new VoucherOrder();
//        voucherOrder.setId(orderId);
//        voucherOrder.setUserId(userId);
//        voucherOrder.setVoucherId(voucherId);
//放入阻塞队列
//        orderTasks.add(voucherOrder);
        //3返回订单id（落库由 Lua XADD + Stream 消费者异步完成）
        return Result.ok(orderId);
    }
//    @Override
//    public Result seckillVoucher(Long voucherId) {
//        //获取用户
//        Long userId = UserHolder.getUser().getId();
//        //执行lua脚本
//        Long result = stringRedisTemplate.execute(
//                SECKILL_SCRIPT,
//                Collections.emptyList(),
//                voucherId.toString(),
//                userId.toString()
//        );
//        //判断结果是否为0
//        int r = result.intValue();
//        if (r != 0) {
//            //2.1不为0，没有购买资格
//            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
//        }
//
//        //2.2为零，有购买资格，把下单信息保存到阻塞队列
//        VoucherOrder voucherOrder = new VoucherOrder();
//        long orderId = redisIdWorker.nextId("order");
//        voucherOrder.setId(orderId);
//        voucherOrder.setUserId(userId);
//        voucherOrder.setVoucherId(voucherId);
//
//        // 保存代理对象
//        this.proxy = (IVoucherOrderService) AopContext.currentProxy();
//
//        //放入阻塞队列
//        orderTasks.add(voucherOrder);
//        //3返回订单id
//        return Result.ok(orderId);
//    }

    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();

        // 查询订单
        int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
        // 判断是否存在
        if (count > 0) {
            log.error("用户已经购买过一次");
            return;
        }

        // 扣减库存 - 修复：应该是 voucher_id = voucherId，不是 userId
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId)  // 修复：原来是 .eq("voucher_id", voucherOrder.getUserId())
                .gt("stock", 0)
                .update();

        if (!success) {
            log.error("库存不足");
            return;
        }
        //创建订单
        save(voucherOrder);
    }

    // ==================== 以下是注释掉的原始代码（使用锁和数据库判断的方式） ====================

//    public Result seckillVoucher(Long voucherId) {
//        //1.查询优惠券
//        SeckillVoucher voucher = seckillVoucherService.getById(voucherId);
//        //2.判断秒杀受否开始
//        if(voucher.getBeginTime().isAfter(LocalDateTime.now()))
//        {
//            //尚未开始
//            return Result.fail("秒杀尚未开始");
//        }
//        //3.判断秒杀是否结束
//        if(voucher.getEndTime().isBefore(LocalDateTime.now()))
//        {
//            return Result.fail("秒杀已经结束");
//        }//4.判断库存是否充足
//        if(voucher.getStock()<1)
//        {
//            return Result.fail("库存不足");
//        }
//        Long userId=UserHolder.getUser().getId();
//        //创建锁对象
//        // SimpleRedisLock lock= new SimpleRedisLock("order:"+userId,stringRedisTemplate);
//        RLock lock = redissonClient.getLock("order:" + userId);
//
//        //获取锁
//        boolean isLock=lock.tryLock();
//        if(!isLock)
//        {
//            //获取锁失败，返回错误或重试
//            return Result.fail("不允许重复下单");
//        }
//        try{
//            //获取代理对象
//            IVoucherOrderService proxy=(IVoucherOrderService) AopContext.currentProxy();
//            return proxy.createVouncherOrder(voucherId);
//        }
//        finally {
//            //释放锁
//            lock.unlock();
//        }
//    }
}

// ==================== 以下是原始的 createVouncherOrder 方法（需要配合上面的注释代码使用） ====================
//    @Transactional
//    public Result createVouncherOrder(Long voucherId) {
//        Long userId = UserHolder.getUser().getId();
//
//        // 查询订单
//        int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
//        // 判断是否存在
//        if (count > 0) {
//            return Result.fail("用户已经购买过一次");
//        }
//
//        // 扣减库存
//        boolean success = seckillVoucherService.update()
//                .setSql("stock = stock -1")
//                .eq("voucher_id", voucherId)
//                .gt("stock", 0)
//                .update();
//
//        if (!success) {
//            return Result.fail("库存不足");
//        }
//
//        // 创建订单
//        VoucherOrder voucherOrder = new VoucherOrder();
//        long orderId = redisIdWorker.nextId("order");
//        voucherOrder.setId(orderId);
//        voucherOrder.setUserId(userId);
//        voucherOrder.setVoucherId(voucherId);
//        save(voucherOrder);
//
//        // 返回订单id
//        return Result.ok(orderId);
//    }