package com.hmdp.utils;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

@Component
public class RedisIdWorker {
    private static final long BEGIN_TIMESTAMP = 1640995200L;  // 注意：应该是10位数时间戳
    private static final int COUNT_BITS = 32;

    @Autowired  // 添加这个注解
    private StringRedisTemplate stringRedisTemplate;

    public Long nextId(String keyPrefix) {
        // 添加空值检查
        if (stringRedisTemplate == null) {
            throw new RuntimeException("RedisTemplate未注入");
        }

        // 1.生成时间戳
        LocalDateTime now = LocalDateTime.now();
        long nowSecond = now.toEpochSecond(ZoneOffset.UTC);
        long timestamp = nowSecond - BEGIN_TIMESTAMP;

        // 2.生成序列号
        String date = now.format(DateTimeFormatter.ofPattern("yyyy:MM:dd"));
        // 注意：key格式建议加上冒号分隔
        String key = "icr:" + keyPrefix + ":" + date;
        Long count = stringRedisTemplate.opsForValue().increment(key);

        // 3.设置过期时间（可选）
        if (count != null && count == 1) {
            stringRedisTemplate.expire(key, 2, java.util.concurrent.TimeUnit.DAYS);
        }

        // 4.拼接并返回
        return (timestamp << COUNT_BITS) | count;
    }

    public static void main(String args[]) {
        LocalDateTime time = LocalDateTime.of(2022, 1, 1, 0, 0, 0);
        long second = time.toEpochSecond(ZoneOffset.UTC);
        System.out.println("second =" + second);  // 应该是：1640995200
    }
}