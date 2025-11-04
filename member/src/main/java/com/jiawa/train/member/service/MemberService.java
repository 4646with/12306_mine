package com.jiawa.train.member.service;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.ObjectUtil;
import com.jiawa.train.common.exception.BusinessException;
import com.jiawa.train.common.exception.BusinessExceptionEnum;
import com.jiawa.train.common.util.JwtUtil;
import com.jiawa.train.common.util.SnowUtil;
import com.jiawa.train.member.domain.Member;
import com.jiawa.train.member.domain.MemberExample;
import com.jiawa.train.member.mapper.MemberMapper;
import com.jiawa.train.member.req.MemberLoginReq;
import com.jiawa.train.member.req.MemberRegisterReq;
import com.jiawa.train.member.req.MemberSendCodeReq;
import com.jiawa.train.member.resp.MemberLoginResp;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.Resource;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Service
public class MemberService {

    private static final Logger LOG = LoggerFactory.getLogger(MemberService.class);

    // Redis中存储手机号的Set key
    private static final String MOBILE_SET_KEY = "member:mobile:set";

    // 布隆过滤器名称
    private static final String MOBILE_BLOOM_FILTER = "member:mobile:bloom";

    @Resource
    private MemberMapper memberMapper;

    @Resource
    private RedisTemplate<String, String> redisTemplate;

    @Resource
    private RedissonClient redissonClient;

    // 布隆过滤器
    private RBloomFilter<String> mobileBloomFilter;

    @PostConstruct
    public void init() {
        // 初始化布隆过滤器
        mobileBloomFilter = redissonClient.getBloomFilter(MOBILE_BLOOM_FILTER);
        // 初始化布隆过滤器，预计插入1000000条数据，误判率为0.01
        mobileBloomFilter.tryInit(1000000, 0.01);

        // 将数据库中已有的手机号加载到Redis Set和布隆过滤器中
        loadExistingMobiles();
    }

    /**
     * 将数据库中已有的手机号加载到Redis Set和布隆过滤器中
     */
    private void loadExistingMobiles() {
        LOG.info("开始加载数据库中已有的手机号到Redis中");
        MemberExample example = new MemberExample();
        List<Member> members = memberMapper.selectByExample(example);
        for (Member member : members) {
            redisTemplate.opsForSet().add(MOBILE_SET_KEY, member.getMobile());
            mobileBloomFilter.add(member.getMobile());
        }
        LOG.info("加载完成，共加载 {} 个手机号", members.size());
    }

    public int count() {
        return Math.toIntExact(memberMapper.countByExample(null));
    }

    public long register(MemberRegisterReq req) {
        String mobile = req.getMobile();

        // 使用布隆过滤器快速判断手机号是否可能已存在
        if (!mobileBloomFilter.contains(mobile)) {
            LOG.info("布隆过滤器判断手机号不存在，可以注册: {}", mobile);
        } else {
            // 布隆过滤器判断可能存在，需要进一步检查Redis Set和数据库
            LOG.info("布隆过滤器判断手机号可能存在，进一步检查: {}", mobile);

            // 检查Redis Set
            Boolean isMember = redisTemplate.opsForSet().isMember(MOBILE_SET_KEY, mobile);
            if (Boolean.TRUE.equals(isMember)) {
                LOG.info("Redis Set中已存在该手机号: {}", mobile);
                throw new RuntimeException("手机号已存在");
            }

            // Redis Set中不存在，再查询数据库确认
            Member memberDB = selectByMobile(mobile);
            if (ObjectUtil.isNotNull(memberDB)) {
                // 数据库中确实存在，同步到Redis和布隆过滤器
                redisTemplate.opsForSet().add(MOBILE_SET_KEY, mobile);
                mobileBloomFilter.add(mobile);
                LOG.info("数据库中已存在该手机号: {}", mobile);
                throw new RuntimeException("手机号已存在");
            }
        }

        Member member = new Member();
        member.setId(SnowUtil.getSnowflakeNextId());
        member.setMobile(mobile);
        memberMapper.insert(member);

        // 同步到Redis Set和布隆过滤器
        redisTemplate.opsForSet().add(MOBILE_SET_KEY, mobile);
        mobileBloomFilter.add(mobile);

        // 设置过期时间，防止数据一直累积
        redisTemplate.expire(MOBILE_SET_KEY, 30, TimeUnit.DAYS);

        return member.getId();
    }

    public void sendCode(MemberSendCodeReq req) {
        String mobile = req.getMobile();
        Member memberDB = selectByMobile(mobile);

        // 如果手机号不存在，则插入一条记录
        if (ObjectUtil.isNull(memberDB)) {
            LOG.info("手机号不存在，插入一条记录");
            Member member = new Member();
            member.setId(SnowUtil.getSnowflakeNextId());
            member.setMobile(mobile);
            memberMapper.insert(member);

            // 同步到Redis Set和布隆过滤器
            redisTemplate.opsForSet().add(MOBILE_SET_KEY, mobile);
            mobileBloomFilter.add(mobile);
        } else {
            LOG.info("手机号存在，不插入记录");
        }

        // 生成验证码
        // String code = RandomUtil.randomString(4);
        String code = "8888";
        LOG.info("生成短信验证码：{}", code);

        // 保存短信记录表：手机号，短信验证码，有效期，是否已使用，业务类型，发送时间，使用时间
        LOG.info("保存短信记录表");

        // 对接短信通道，发送短信
        LOG.info("对接短信通道");
    }

    public MemberLoginResp login(MemberLoginReq req) {
        String mobile = req.getMobile();
        String code = req.getCode();
        Member memberDB = selectByMobile(mobile);

        LOG.info("用户登录，手机号：{}，验证码：{}", mobile, code);
        LOG.info("数据库中的用户信息：{}", memberDB);

        // 如果手机号不存在，则插入一条记录
        if (ObjectUtil.isNull(memberDB)) {
            LOG.error("手机号不存在，抛出异常");
            throw new BusinessException(BusinessExceptionEnum.MEMBER_MOBILE_NOT_EXIST);
        }

        // 校验短信验证码
        if (!"8888".equals(code)) {
            LOG.error("短信验证码错误，抛出异常");
            throw new BusinessException(BusinessExceptionEnum.MEMBER_MOBILE_CODE_ERROR);
        }

        MemberLoginResp memberLoginResp = BeanUtil.copyProperties(memberDB, MemberLoginResp.class);
        LOG.info("复制属性后的memberLoginResp：{}", memberLoginResp);
        String token = JwtUtil.createToken(memberLoginResp.getId(), memberLoginResp.getMobile());
        memberLoginResp.setToken(token);
        LOG.info("设置token后的memberLoginResp：{}", memberLoginResp);
        return memberLoginResp;
    }

    private Member selectByMobile(String mobile) {
        MemberExample memberExample = new MemberExample();
        memberExample.createCriteria().andMobileEqualTo(mobile);
        List<Member> list = memberMapper.selectByExample(memberExample);
        if (CollUtil.isEmpty(list)) {
            return null;
        } else {
            return list.get(0);
        }
    }
}
