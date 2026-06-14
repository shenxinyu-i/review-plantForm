package com.hmdp.utils;

import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Shop;
import io.lettuce.core.dynamic.annotation.CommandNaming;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static com.hmdp.utils.RedisConstants.*;

@Slf4j
@Component
public class CacheClient {
    @Resource
    StringRedisTemplate stringRedisTemplate;
    private static final ExecutorService CACHE_REBUILD_EXECUTOR= Executors.newFixedThreadPool(10);
    public void set(String key, Object value, Long time, TimeUnit unit)
    {
        stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(value),time,unit);

    }
    public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit)
    {
        //设置逻辑过期
        RedisData redisData =new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
        //写入redis
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(redisData));
    }

    public <R,ID> R queryWithPassThrough(String keyPrefix, ID id, Class<R> type, Function<ID,R>dbFallback,Long time,TimeUnit unit)
    {
        String key=keyPrefix+id;
        //1从redis查询商铺缓存
        String json=   stringRedisTemplate.opsForValue().get(key);
        //2判断是否存在
        if(StrUtil.isNotBlank(json))
        {//3存在，直接返回

            return JSONUtil.toBean(json,type);
        }

        //判断命中的是否是空值
        if(json!=null)
        {
            return null;
        }
        //4不存在，根据id查询数据库
        R r=dbFallback.apply(id);
        //不存在返回错误
        if(r==null)
        {
            //将空值写入redis
            stringRedisTemplate.opsForValue().set(key,"",CACHE_NULL_TTL,TimeUnit.MINUTES);
            return null;
        }
        //存在，写入Redis
        this.set(key,r,time,unit);
        return r;
    }

    public <R,ID> R queryWithLogicalExpire(String keyPrefix, String keyLock, ID id,
                                           Class<R> type, Function<ID, R> dbFallback,
                                           Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);

        // 情况1：缓存不存在 → 查数据库并写入缓存
        if (StrUtil.isBlank(json)) {
            System.out.println(">>> 缓存不存在，直接查数据库，id: " + id);
            R r = dbFallback.apply(id);
            if (r != null) {
                // 写入缓存（带逻辑过期时间）
                this.setWithLogicalExpire(key, r, time, unit);
                System.out.println(">>> 缓存写入完成，id: " + id);
            }
            return r;
        }

        // 情况2：缓存存在，处理逻辑过期
        System.out.println(">>> 缓存存在，处理逻辑过期，id: " + id);
        RedisData redisData = JSONUtil.toBean(json, RedisData.class);
        JSONObject data = (JSONObject) redisData.getData();
        R r = JSONUtil.toBean(data, type);
        LocalDateTime expireTime = redisData.getExpireTime();

        // 未过期，直接返回
        if (expireTime.isAfter(LocalDateTime.now())) {
            return r;
        }

        // 已过期，尝试获取锁重建
        String lockKey = keyLock + id;
        boolean isLock = tryLock(lockKey);

        if (isLock) {
            // 双重检查
            String checkJson = stringRedisTemplate.opsForValue().get(key);
            if (StrUtil.isNotBlank(checkJson)) {
                RedisData checkData = JSONUtil.toBean(checkJson, RedisData.class);
                if (checkData.getExpireTime().isAfter(LocalDateTime.now())) {
                    unlock(lockKey);
                    JSONObject checkDataObj = (JSONObject) checkData.getData();
                    return JSONUtil.toBean(checkDataObj, type);
                }
            }

            // 异步重建
            ID finalId = id;

            CACHE_REBUILD_EXECUTOR.submit(() -> {
                try {
                    System.out.println("    --- 异步任务开始执行，id: " + finalId);
                    R newR = dbFallback.apply(finalId);
                    if (newR != null) {
                        setWithLogicalExpire(key, newR, time, unit);
                        System.out.println("    --- 异步重建完成，id: " + finalId);
                    }
                } finally {
                    unlock(lockKey);
                }
            });
        }

        // 返回旧数据
        return r;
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

}
