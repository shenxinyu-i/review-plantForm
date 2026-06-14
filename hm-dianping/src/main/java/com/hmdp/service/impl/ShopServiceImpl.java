package com.hmdp.service.impl;

import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.service.IShopService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.RedisData;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.web.ReactiveSortHandlerMethodArgumentResolver;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;

import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.*;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {

    @Resource
    private CacheClient cacheClient;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    private RedisData redisData;
    private static final ExecutorService CACHE_REBUILD_EXECUTOR= Executors.newFixedThreadPool(10);
    @Override
    public Result queryByid(Long id) {
//        String key=CACHE_SHOP_KEY+id;
//        //1从redis查询商铺缓存
//     String shopJson=   stringRedisTemplate.opsForValue().get(key);
//        //2判断是否存在
//        if(StrUtil.isNotBlank(shopJson))
//        {//3存在，直接返回
//            Shop shop= JSONUtil.toBean(shopJson,Shop.class);
//            return Result.ok(shop);
//        }
//
//        //判断命中的是否是空值
//        if(shopJson!=null)
//        {
//            return Result.fail("店铺信息不存在");
//        }
//        //4不存在，根据id查询数据库
//        Shop shop=getById(id);
//        //不存在返回错误
//        if(shop==null)
//        {
//            //将空值写入redis
//            stringRedisTemplate.opsForValue().set(key,"",CACHE_NULL_TTL,TimeUnit.MINUTES);
//            return Result.fail("店铺不存在");
//        }
//        //存在，写入Redis
//        stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(shop),CACHE_SHOP_TTL, TimeUnit.MINUTES);
//        return Result.ok(shop);
        //缓存穿透
//        Shop shop=queryWithPassThrough(id);

        //用互斥锁解决缓存击穿
//        Shop shop =queryWithMutex(id);

        //用逻辑过期解决缓存过期
//        Shop shop=queryWithLogicalExpire(id);

        //使用封装的redis工具类实现缓存穿透
//        Shop shop =cacheClient.queryWithPassThrough(CACHE_SHOP_KEY,id,Shop.class,this::getById,CACHE_SHOP_TTL,TimeUnit.MINUTES);
//使用封装的redis工具来通过逻辑过期解决缓存过期
        Shop shop=cacheClient.queryWithLogicalExpire(CACHE_SHOP_KEY,LOCK_SHOP_KEY,id,Shop.class,this::getById,20L,TimeUnit.SECONDS);
        if(shop==null)
        {
            return Result.fail("店铺不存在");
        }
        //返回
        return Result.ok(shop);

    }
    public Shop queryWithLogicalExpire(Long id) {
        String key = CACHE_SHOP_KEY + id;
        String shopJson = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isBlank(shopJson)) {
            return null;
        }

        RedisData redisData = JSONUtil.toBean(shopJson, RedisData.class);
        JSONObject data = (JSONObject) redisData.getData();
        Shop shop = JSONUtil.toBean(data, Shop.class);
        LocalDateTime expireTime = redisData.getExpireTime();

        if (expireTime.isAfter(LocalDateTime.now())) {
            return shop;
        }

        String lockKey = LOCK_SHOP_KEY + id;
        boolean isLock = tryLock(lockKey);

        if (isLock) {
            // 1. 添加日志：确认是否进入锁
            System.out.println(">>> 获取锁成功，准备提交异步任务，id: " + id);

            CACHE_REBUILD_EXECUTOR.submit(() -> {
                // 2. 添加日志：确认异步任务是否开始执行
                System.out.println("    --- 异步任务开始执行，id: " + id);
                try {
                    this.saveShopToRedis(id, 20L);
                    // 3. 添加日志：确认 saveShopToRedis 是否执行完成
                    System.out.println("    --- saveShopToRedis 执行完成，id: " + id);
                } catch (Exception e) {
                    // 4. 打印异常堆栈，这是最关键的一步！
                    System.out.println("    !!! 异步任务异常，id: " + id);
                    e.printStackTrace();
                } finally {
                    unlock(lockKey);
                }
            });

            // 5. 添加日志：确认主线程准备重新查询Redis
            System.out.println(">>> 主线程等待后重新查询Redis，id: " + id);
            try {
                Thread.sleep(50);
                String newShopJson = stringRedisTemplate.opsForValue().get(key);
                if (StrUtil.isNotBlank(newShopJson)) {
                    RedisData newRedisData = JSONUtil.toBean(newShopJson, RedisData.class);
                    JSONObject newData = (JSONObject) newRedisData.getData();
                    return JSONUtil.toBean(newData, Shop.class);
                }
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }

        return shop;
    }
    public Shop queryWithPassThrough(Long id)
    {
        String key=CACHE_SHOP_KEY+id;
        //1从redis查询商铺缓存
        String shopJson=   stringRedisTemplate.opsForValue().get(key);
        //2判断是否存在
        if(StrUtil.isNotBlank(shopJson))
        {//3存在，直接返回

            return JSONUtil.toBean(shopJson,Shop.class);
        }

        //判断命中的是否是空值
        if(shopJson!=null)
        {
            return null;
        }
        //4不存在，根据id查询数据库
        Shop shop=getById(id);
        //不存在返回错误
        if(shop==null)
        {
            //将空值写入redis
            stringRedisTemplate.opsForValue().set(key,"",CACHE_NULL_TTL,TimeUnit.MINUTES);
            return null;
        }
        //存在，写入Redis
        stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(shop),CACHE_SHOP_TTL, TimeUnit.MINUTES);
        return shop;
    }

    @Override
    @Transactional
    public Result updateShop(Shop shop) {
        Long id=shop.getId();
        if(id==null)
        {
            return Result.fail("店铺id不存在");
        }
        //更新数据库
        updateById(shop);
        //删除缓存
        stringRedisTemplate.delete(CACHE_SHOP_KEY+id);

        return Result.ok();
    }
    private boolean tryLock(String key)
    {
   Boolean flag=stringRedisTemplate.opsForValue().setIfAbsent(key,"1",LOCK_SHOP_TTL,TimeUnit.SECONDS);
        return BooleanUtil.isTrue(flag);

    }
    private void unlock(String key)
    {
        stringRedisTemplate.delete(key);
    }
    public void saveShopToRedis(Long id,Long expireSeconds) {
        try {
            System.out.println("=== saveShopToRedis 开始执行 ===");

            //查询店铺数据
            Shop shop = getById(id);
            System.out.println("查询到的店铺: " + (shop != null ? shop.getName() : "null"));

            if (shop == null) {
                System.out.println("店铺不存在，id: " + id);
                return;
            }

            //封装逻辑过期时间
            RedisData redisData = new RedisData();
            redisData.setData(shop);
            redisData.setExpireTime(LocalDateTime.now().plusSeconds(expireSeconds));

            // 转成JSON并打印
            String jsonStr = JSONUtil.toJsonStr(redisData);
            System.out.println("要写入Redis的JSON: " + jsonStr);

            // 写入redis
            stringRedisTemplate.opsForValue().set(CACHE_SHOP_KEY + id, jsonStr);
            System.out.println("写入Redis完成");

            // 验证是否写入成功
            String saved = stringRedisTemplate.opsForValue().get(CACHE_SHOP_KEY + id);
            System.out.println("验证读取: " + saved);

        } catch (Exception e) {
            System.out.println("!!! saveShopToRedis 异常 !!!");
            e.printStackTrace();  // 打印异常堆栈
        }
    }
}
