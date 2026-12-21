-- V46: 灾备切换(设计:灾备切换设计_精简定稿.md)
-- 关系静态角色 + active_side 运行态指针 + 切换工单表。
-- 约定:新表不加外键、无生成列,业务约束在程序层;sync_task 零改动(单向守卫在代码)。
ALTER TABLE cluster_relation
    ADD COLUMN service_domain VARCHAR(128) NULL COMMENT '服务域名(业务访问入口)' AFTER description,
    ADD COLUMN active_side VARCHAR(16) NOT NULL DEFAULT 'PRIMARY'
        COMMENT '当前承载方 PRIMARY/STANDBY(域名应绑定的集群);角色永不互换,只有此指针翻转' AFTER service_domain;

CREATE TABLE relation_failover (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    relation_id BIGINT NOT NULL,
    switch_type VARCHAR(16) NOT NULL COMMENT 'SWITCHOVER=主->备承载 / FAILBACK=回切',
    mode VARCHAR(16) NOT NULL COMMENT 'PLANNED/EMERGENCY',
    post_hoc TINYINT(1) NOT NULL DEFAULT 0 COMMENT '事后补登记(平台缺席的外部切换)',
    forced TINYINT(1) NOT NULL DEFAULT 0 COMMENT '预留强切标记,当前无入口',
    state VARCHAR(24) NOT NULL COMMENT 'PRECHECKING/AWAITING_TRAFFIC/DONE/ABORTED',
    from_cluster_id BIGINT NOT NULL,
    to_cluster_id BIGINT NOT NULL,
    rpo_seconds_at_switch BIGINT NULL COMMENT '保险丝时刻最后已知 RPO;不可知则 NULL',
    rpo_unknown TINYINT(1) NOT NULL DEFAULT 0 COMMENT '1=源侧不可达,实际丢失>=最后已知值',
    precheck_json JSON NULL COMMENT '预检快照(提示级,含探测来源)',
    operator VARCHAR(128) NOT NULL,
    note VARCHAR(1024) NULL,
    switched_at DATETIME(3) NULL COMMENT '外部实际完成切换时刻(补登记手填)',
    version BIGINT NOT NULL DEFAULT 0,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    finished_at DATETIME(3) NULL,
    KEY idx_failover_relation (relation_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
