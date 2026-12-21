package io.github.susongyan.redisops.platform.domain.relation;

import java.util.List;

/**
 * 主机名解析端口:输入主机名(或 IP 字面量),返回解析出的 IP 字面量列表。
 * 字面量输入原样返回;解析失败以异常表达,由调用方决定降级方式。
 */
public interface DomainResolver {

    List<String> resolve(String host);
}
