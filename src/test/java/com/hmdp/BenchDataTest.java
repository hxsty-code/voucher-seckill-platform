package com.hmdp;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.annotation.Resource;
import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@SpringBootTest
class BenchDataTest {

    private static final int START = 100001;
    private static final int COUNT = 1000;

    @Resource
    private JdbcTemplate jdbcTemplate;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Test
    void prepareSeckillUsers() throws Exception {
        // 1. 幂等：先删掉上一次可能留下的测试用户
        jdbcTemplate.update("DELETE FROM tb_user WHERE id BETWEEN ? AND ?", START, START + COUNT - 1);

        // 2. 插 1000 个测试用户（phone 不写：email_login.sql 已把它改成可空）
        for (int i = 0; i < COUNT; i++) {
            long id = START + i;
            jdbcTemplate.update(
                    "INSERT INTO tb_user (id, email, nick_name, icon) VALUES (?, ?, ?, ?)",
                    id, "bench_" + id + "@test.local", "bench_" + id, "");
        }

        // 3. 给每个用户写一份 Redis 登录态，并导出给 JMeter 用的 CSV
        String csvPath = Paths.get("bench-users.csv").toAbsolutePath().toString();
        BufferedWriter writer = Files.newBufferedWriter(Paths.get(csvPath), StandardCharsets.UTF_8);
        writer.write("token,userId");
        writer.newLine();
        for (int i = 0; i < COUNT; i++) {
            long id = START + i;
            String token = "bench-" + id;
            Map<String, String> hash = new HashMap<>();
            hash.put("id", String.valueOf(id));
            hash.put("nickName", "bench_" + id);
            hash.put("icon", "");
            String key = "login:token:" + token;
            stringRedisTemplate.opsForHash().putAll(key, hash);
            stringRedisTemplate.expire(key, 36000, TimeUnit.MINUTES);
            writer.write(token + "," + id);
            writer.newLine();
        }
        writer.close();
        System.out.println("OK 用户=" + COUNT + " csv=" + csvPath);
    }
}