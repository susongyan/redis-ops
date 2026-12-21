import test from 'node:test'
import assert from 'node:assert/strict'
import {activeSideMeta,dialogStep,domainVerdictMeta,failoverStateMeta,forwardTasks,isOpenFailover,openFailover,parsePrecheck,switchTypeFor,switchTypeLabel,verdictClusterId,worstRpo} from './failoverFlow.js'

test('active side and failover state metadata map known values and degrade gracefully',()=>{
  assert.equal(activeSideMeta('PRIMARY').color,'green')
  assert.equal(activeSideMeta('STANDBY').label,'备集群承载')
  assert.equal(activeSideMeta('WHATEVER').color,'default')
  assert.equal(activeSideMeta(undefined).label,'—')
  assert.equal(failoverStateMeta('PRECHECKING').label,'待停写追平')
  assert.equal(failoverStateMeta('AWAITING_TRAFFIC').color,'orange')
  assert.equal(failoverStateMeta('DONE').color,'green')
  assert.equal(failoverStateMeta('ABORTED').color,'default')
  assert.equal(failoverStateMeta(null).label,'—')
})

test('switch type is inferred from the active_side pointer, roles never swap',()=>{
  assert.equal(switchTypeFor('PRIMARY'),'SWITCHOVER')
  assert.equal(switchTypeFor('STANDBY'),'FAILBACK')
  // 兜底:指针缺失按主承载(后端列默认 PRIMARY)
  assert.equal(switchTypeFor(undefined),'SWITCHOVER')
  assert.equal(switchTypeLabel('FAILBACK'),'回切（备 → 主）')
  assert.equal(switchTypeLabel('SWITCHOVER'),'主备切换（主 → 备）')
})

test('openFailover picks the latest open ticket and ignores closed ones',()=>{
  const tickets=[{id:1,state:'DONE'},{id:2,state:'ABORTED'},{id:3,state:'AWAITING_TRAFFIC'},{id:4,state:'PRECHECKING'}]
  assert.equal(openFailover(tickets).id,3)
  assert.equal(openFailover([{id:9,state:'DONE'}]),null)
  assert.equal(openFailover(null),null)
  assert.equal(isOpenFailover({state:'PRECHECKING'}),true)
  assert.equal(isOpenFailover({state:'DONE'}),false)
  assert.equal(isOpenFailover(null),false)
})

test('forwardTasks filters by direction and terminal statuses, matching the backend guard',()=>{
  const tasks=[
    {id:1,sourceClusterId:11,targetClusterId:22,status:'CAUGHT_UP',lastRpoSeconds:0},
    {id:2,sourceClusterId:11,targetClusterId:22,status:'FINISHED',lastRpoSeconds:0},
    {id:3,sourceClusterId:11,targetClusterId:22,status:'CANCELLED'},
    {id:4,sourceClusterId:22,targetClusterId:11,status:'INCR_SYNCING',lastRpoSeconds:2},
    {id:5,sourceClusterId:11,targetClusterId:22,status:'PAUSED',lastRpoSeconds:null},
    {id:6,sourceClusterId:11,targetClusterId:22,status:'FAILED',lastRpoSeconds:7}
  ]
  const forward=forwardTasks(tasks,11,22)
  assert.deepEqual(forward.map(t=>t.id),[1,5,6])
  assert.deepEqual(forwardTasks(null,11,22),[])
})

test('worstRpo is the minimum known RPO among forward tasks (fuse-time bookkeeping)',()=>{
  assert.equal(worstRpo([{lastRpoSeconds:5},{lastRpoSeconds:2},{lastRpoSeconds:null}]),2)
  assert.equal(worstRpo([{lastRpoSeconds:0}]),0)
  assert.equal(worstRpo([{lastRpoSeconds:null}]),null)
  assert.equal(worstRpo([]),null)
  assert.equal(worstRpo(null),null)
})

test('parsePrecheck parses snapshots and degrades silently on bad input',()=>{
  const snapshot=parsePrecheck(JSON.stringify({source:'task-derived; platform does not probe redis',desiredRpoSeconds:5,activeSide:'PRIMARY',latestTask:{id:8,status:'CAUGHT_UP',lastRpoSeconds:1,lastError:null}}))
  assert.equal(snapshot.desiredRpoSeconds,5)
  assert.equal(snapshot.latestTask.status,'CAUGHT_UP')
  assert.equal(snapshot.latestTask.id,8)
  // 对象直入也接受(与后端返回的 JSON 字符串解耦)
  assert.equal(parsePrecheck({latestTask:null}).latestTask,null)
  assert.equal(parsePrecheck(null),null)
  assert.equal(parsePrecheck('not json'),null)
  assert.equal(parsePrecheck('123'),null)
})

test('dialogStep walks 0 -> 1 -> 2 with the ticket lifecycle',()=>{
  assert.equal(dialogStep(null),0)
  assert.equal(dialogStep({state:'PRECHECKING'}),1)
  assert.equal(dialogStep({state:'AWAITING_TRAFFIC'}),2)
  // 闭环工单不驱动面板
  assert.equal(dialogStep({state:'DONE'}),0)
  assert.equal(dialogStep({state:'ABORTED'}),0)
})

test('domain verdict metadata maps known values and degrades gracefully',()=>{
  assert.equal(domainVerdictMeta('PRIMARY').color,'green')
  assert.equal(domainVerdictMeta('STANDBY').label,'域名指向备集群')
  assert.equal(domainVerdictMeta('MIXED').color,'red')
  assert.equal(domainVerdictMeta('UNRECOGNIZED').label,'未识别（疑似 VIP/代理）')
  assert.equal(domainVerdictMeta('RESOLVE_FAILED').color,'red')
  assert.equal(domainVerdictMeta('NO_DOMAIN').label,'未配置服务域名')
  assert.equal(domainVerdictMeta(undefined).label,'—')
})

test('verdictClusterId resolves the pointed side and refuses to conclude otherwise',()=>{
  assert.equal(verdictClusterId({verdict:'PRIMARY'},11,22),11)
  assert.equal(verdictClusterId({verdict:'STANDBY'},11,22),22)
  // MIXED/UNRECOGNIZED/RESOLVE_FAILED/NO_DOMAIN/空 一律不下结论
  for(const v of ['MIXED','UNRECOGNIZED','RESOLVE_FAILED','NO_DOMAIN'])
    assert.equal(verdictClusterId({verdict:v},11,22),null)
  assert.equal(verdictClusterId(null,11,22),null)
})
