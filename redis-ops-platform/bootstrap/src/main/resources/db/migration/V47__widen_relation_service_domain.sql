-- 服务域名放宽:实际使用填的是节点地址清单(如 example.com:6380,... 六个约 176 字符),
-- VARCHAR(128) 装不下会直接 DATABASE_ERROR;扩到 512(与 description 同级)。纯加宽,瞬时 DDL,无数据改写。
ALTER TABLE cluster_relation MODIFY COLUMN service_domain VARCHAR(512) NULL COMMENT '业务服务入口域名或地址清单,多个用逗号分隔(可带端口,检查时忽略端口)';
