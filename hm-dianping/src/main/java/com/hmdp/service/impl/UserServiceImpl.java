package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.RandomUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.LoginFormDTO;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.User;
import com.hmdp.mapper.UserMapper;
import com.hmdp.service.IUserService;
import com.hmdp.utils.RegexUtils;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import javax.servlet.http.HttpSession;
import java.rmi.server.ObjID;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.RedisConstants.*;
import static com.hmdp.utils.SystemConstants.USER_NICK_NAME_PREFIX;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class UserServiceImpl extends ServiceImpl<UserMapper, User> implements IUserService {

    @Resource
    StringRedisTemplate stringRedisTemplate;
    @Override
    public Result sendCode(String phone, HttpSession session)
    {
        return null;
    }

    @Override
    public Result login(LoginFormDTO loginForm, HttpSession session) {
        //校验手机号和验证码
        String phone=loginForm.getPhone();
        if(RegexUtils.isPhoneInvalid(phone))
        {//如果不符合，返回错误信息
            return Result.fail("手机号格式错误");
        }
        //从redis里查用户
        Object cacheCode =stringRedisTemplate.opsForValue().get(LOGIN_CODE_KEY+phone);
        String code=loginForm.getCode();
        if(cacheCode==null||!cacheCode.toString().equals(code))
        {
            //不一致报错

            return Result.fail("验证码失败" );
        }


        //一致，根据手机号查询用户
      User user=  query().eq("phone",phone).one();
        //判断用户是否存在
        if(user==null)
        {
            //不存在，创建新用户并保存
         user = createUserByPhone(phone);

        }


// 保存用户信息到redis
// 随机生成token作为登记令牌
        String token = UUID.randomUUID().toString();
// 将User对象转为Hash存储
        UserDTO userDTO = BeanUtil.copyProperties(user, UserDTO.class);
        Map<String, Object> userMap = BeanUtil.beanToMap(userDTO);

// 手动将所有的value转换为String
        Map<String, String> stringUserMap = new HashMap<>();
        userMap.forEach((key, value) -> {
            if (value != null) {
                stringUserMap.put(key, value.toString());
            }
        });

// 存储
        String tokenKey = LOGIN_USER_KEY + token;
        stringRedisTemplate.opsForHash().putAll(tokenKey, stringUserMap);
// 设置有效期
        stringRedisTemplate.expire(tokenKey, LOGIN_USER_TTL, TimeUnit.MINUTES);
// 返回token
        return Result.ok(token);  // 注意这里应该返回token
    }

    private User createUserByPhone(String phone) {
        User user=new User();
        user.setPhone(phone);
        user.setNickName(USER_NICK_NAME_PREFIX+ RandomUtil.randomString(10));
        //保存用户
        save(user);
        return user;
    }
}
