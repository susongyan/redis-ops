package io.github.susongyan.redisops.platform.infrastructure.persistence;

import io.github.susongyan.redisops.platform.domain.relation.*;
import org.apache.ibatis.annotations.*;
import java.util.List;

@Mapper
public interface FailoverMapper {
    // Column order must match the RelationFailover record components (positional constructor mapping).
    String COLUMNS = "id,relation_id,switch_type,mode,post_hoc,forced,state,from_cluster_id,to_cluster_id,"
            + "rpo_seconds_at_switch,rpo_unknown,CAST(precheck_json AS CHAR) precheck_json,operator,note,"
            + "switched_at,version,created_at,updated_at,finished_at";
    @Insert("""
            INSERT INTO relation_failover(relation_id,switch_type,mode,post_hoc,forced,state,from_cluster_id,
              to_cluster_id,rpo_seconds_at_switch,rpo_unknown,precheck_json,operator,note,switched_at)
            VALUES(#{relationId},#{switchType},#{mode},#{postHoc},#{forced},#{state},#{fromClusterId},
              #{toClusterId},#{rpoSecondsAtSwitch},#{rpoUnknown},CAST(#{precheckJson} AS JSON),#{operator},
              #{note},#{switchedAt})
            """)
    @Options(useGeneratedKeys = true, keyProperty = "id")
    void insert(Row row);
    @Select("SELECT " + COLUMNS + " FROM relation_failover WHERE id=#{id}")
    RelationFailover find(long id);
    @Select("SELECT " + COLUMNS + " FROM relation_failover WHERE relation_id=#{relationId} ORDER BY id DESC")
    List<RelationFailover> findByRelation(long relationId);
    @Select("SELECT COUNT(*) FROM relation_failover WHERE relation_id=#{relationId} AND state IN ('PRECHECKING','AWAITING_TRAFFIC')")
    long countOpen(long relationId);
    @Update("""
            UPDATE relation_failover SET state=#{row.state},rpo_seconds_at_switch=#{row.rpoSecondsAtSwitch},
              rpo_unknown=#{row.rpoUnknown},note=#{row.note},switched_at=#{row.switchedAt},
              finished_at=#{row.finishedAt},version=version+1
            WHERE id=#{row.id} AND version=#{version}
            """)
    int update(@Param("row") Row row, @Param("version") long version);
    class Row {
        public Long id, rpoSecondsAtSwitch;
        public long relationId, fromClusterId, toClusterId;
        public boolean postHoc, forced, rpoUnknown;
        public String switchType, mode, state, precheckJson, operator, note;
        public java.time.Instant switchedAt, finishedAt;
        static Row from(RelationFailover x) {
            var r = new Row();
            r.id = x.id();
            r.relationId = x.relationId();
            r.switchType = x.switchType().name();
            r.mode = x.mode().name();
            r.postHoc = x.postHoc();
            r.forced = x.forced();
            r.state = x.state().name();
            r.fromClusterId = x.fromClusterId();
            r.toClusterId = x.toClusterId();
            r.rpoSecondsAtSwitch = x.rpoSecondsAtSwitch();
            r.rpoUnknown = x.rpoUnknown();
            r.precheckJson = x.precheckJson();
            r.operator = x.operator();
            r.note = x.note();
            r.switchedAt = x.switchedAt();
            r.finishedAt = x.finishedAt();
            return r;
        }
    }
}
