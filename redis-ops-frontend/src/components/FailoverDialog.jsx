import { useEffect,useState } from 'react'
import { Alert,Button,Checkbox,DatePicker,Descriptions,Form,Input,message,Modal,Radio,Select,Space,Spin,Steps,Tag } from 'antd'
import dayjs from 'dayjs'
import { api } from '../api.js'
import { dialogStep,domainVerdictMeta,forwardTasks,openFailover,parsePrecheck,switchTypeFor,switchTypeLabel,verdictClusterId,worstRpo } from '../failoverFlow.js'

// 灾备切换操作面板(灾备切换设计_精简定稿 §4/§6):平台只停任务+记账,停写/切流量靠勾选确认在外部完成。
// 步骤:0 发起 → 1 停写追平+拉保险丝(PLANNED) → 2 切流量+落账;EMERGENCY 发起即熔断直落 2。
export default function FailoverDialog({open,detail,reload,onClose,clusterName}){
  const [mode,setMode]=useState('PLANNED'),[note,setNote]=useState(''),[stopWrite,setStopWrite]=useState(false),[caughtUp,setCaughtUp]=useState(false),[lossAccepted,setLossAccepted]=useState(false),[dataClass,setDataClass]=useState('STORAGE'),[trafficDone,setTrafficDone]=useState(false),[busy,setBusy]=useState(false),[domainCheck,setDomainCheck]=useState(null),[domainLoaded,setDomainLoaded]=useState(false)
  const ticket=openFailover(detail?.failovers),step=dialogStep(ticket)
  useEffect(()=>{if(open){setMode('PLANNED');setNote('');setStopWrite(false);setCaughtUp(false);setLossAccepted(false);setDataClass('STORAGE');setTrafficDone(false)}},[open,ticket?.id])
  // 域名指向检查(按需同步、不入账):面板打开与每次详情轮询(5s)都取一次——切流量阶段盯域名翻转;
  // 轮询刷新保留旧值(不闪加载态),仅首次无结果时显示检测中
  useEffect(()=>{if(!open||!detail?.relation){setDomainCheck(null);setDomainLoaded(false);return}let stale=false;api.domainCheck(detail.relation.id).then(r=>{if(!stale){setDomainCheck(r);setDomainLoaded(true)}}).catch(()=>{if(!stale){setDomainCheck(null);setDomainLoaded(true)}});return()=>{stale=true}},[open,detail])
  if(!open||!detail?.relation)return null
  const relation=detail.relation
  const type=ticket?.switchType||switchTypeFor(relation.activeSide)
  const label=id=>clusterName?clusterName(id):id
  const from=type==='SWITCHOVER'?relation.primaryClusterId:relation.standbyClusterId,to=type==='SWITCHOVER'?relation.standbyClusterId:relation.primaryClusterId
  const vMeta=domainVerdictMeta(domainCheck?.verdict),verdictAt=verdictClusterId(domainCheck,relation.primaryClusterId,relation.standbyClusterId)
  const domainTag=domainCheck&&domainCheck.verdict!=='NO_DOMAIN'?<Space size={4} wrap>{domainCheck.domain}<Tag color={vMeta.color}>{vMeta.label}</Tag>{domainCheck.consistent===false&&<Tag color="red">与指针不一致</Tag>}{verdictAt===to?<span style={{color:'#389e0d'}}>已指向新承载（{label(to)}）</span>:verdictAt===from?<span style={{color:'#d46b08'}}>仍指向原承载（{label(from)}）</span>:<span style={{color:'#8c8c8c'}}>约 30s DNS 缓存，切换后此处会更新</span>}</Space>:null
  const forward=forwardTasks(detail.tasks,from,to),rpo=worstRpo(forward),rpoKnown=typeof rpo==='number',rpoOk=rpoKnown&&rpo===0
  const precheck=parsePrecheck(ticket?.precheckJson)
  const guard=async(work,done)=>{setBusy(true);try{await work();message.success('操作成功');await reload();done&&onClose()}catch(e){message.error(e.message)}finally{setBusy(false)}}
  const rpoTag=!rpoKnown?<Tag color="red">无法得知</Tag>:rpoOk?<Tag color="green">RPO 0s</Tag>:<Tag color="orange">RPO {rpo}s</Tag>
  return <Modal title={`灾备切换 · ${switchTypeLabel(type)}`} open={open} onCancel={onClose} width={640} footer={null}>
    <Steps size="small" current={step} items={[{title:'发起工单'},{title:'停写追平 · 拉保险丝'},{title:'切流量 · 落账'}]} style={{marginBottom:16}}/>
    {step===0&&<><Alert type="warning" showIcon style={{marginBottom:12}} message="停写与切流量在平台外执行" description="平台只负责停正向同步任务(保险丝)、翻转承载指针(账本)与记录工单。当前承载方由此决定切换类型，角色集群永不互换。"/>
      <Descriptions size="small" column={2} bordered style={{marginBottom:12}} items={[
        {key:'dir',label:'切换方向',children:`${label(from)} → ${label(to)}`},
        {key:'task',label:'正向任务',children:`${forward.length} 个非终态`},
        {key:'rpo',label:'当前 RPO',children:rpoTag},
        {key:'desired',label:'目标 RPO',children:`${relation.desiredRpoSeconds}s`},
        {key:'domain',label:'域名指向',children:domainLoaded?domainTag||'—':<Spin size="small"/>}]}/>
      <Radio.Group value={mode} onChange={e=>setMode(e.target.value)} style={{marginBottom:12}}>
        <Space direction="vertical"><Radio value="PLANNED">计划切换，分步执行，可中止恢复</Radio><Radio value="EMERGENCY">紧急切换——发起即取消全部正向任务，RPO 记为不可知</Radio></Space>
      </Radio.Group>
      <Input.TextArea value={note} onChange={e=>setNote(e.target.value)} placeholder="备注（切换原因/变更单号等）" rows={2} style={{marginBottom:12}}/>
      {mode==='EMERGENCY'&&<Alert type="error" showIcon style={{marginBottom:12}} message="紧急切换将在发起时立即取消全部正向同步任务"/>}
      <Button type={mode==='EMERGENCY'?'primary':'default'} danger={mode==='EMERGENCY'} block loading={busy} onClick={()=>guard(()=>api.initFailover(relation.id,{mode,switchType:type,note}))}>{mode==='EMERGENCY'?'立即紧急切换':'发起切换工单'}</Button></>}
    {step===1&&<>{ticket.rpoUnknown&&<Alert type="error" showIcon style={{marginBottom:12}} message="源侧不可达，最后已知 RPO 不可信"/>}
      <Alert type="warning" showIcon style={{marginBottom:12}} message="先停写、后拉保险丝" description="正向任务是盲写通道，迟到数据会覆盖备集群上的业务新值。请确认源侧已停写并追平后再停任务。"/>
      {!domainLoaded&&<div style={{marginBottom:12,color:'#8c8c8c'}}><Spin size="small"/> 域名指向检测中…</div>}
      {domainLoaded&&domainTag&&<div style={{marginBottom:12}}>域名当前指向:{domainTag}</div>}
      <Space direction="vertical" style={{width:'100%',marginBottom:12}}>
        <Checkbox checked={stopWrite} onChange={e=>setStopWrite(e.target.checked)}>我已在源侧完成停写（外部操作）</Checkbox>
        <Checkbox checked={caughtUp} onChange={e=>setCaughtUp(e.target.checked)}>我已确认增量追平情况：{rpoTag}</Checkbox>
        {!rpoOk&&<Checkbox checked={lossAccepted} onChange={e=>setLossAccepted(e.target.checked)}><span style={{color:'#cf1322'}}>我知晓当前未追平（或有损），停任务后这部分尾部写入将丢失</span></Checkbox>}
      </Space>
      <Radio.Group value={dataClass} onChange={e=>setDataClass(e.target.value)} style={{marginBottom:16}}>
        <Space direction="vertical"><Radio value="STORAGE">存储型，暂停增量同步会断开源连接。中止后若复制历史不足，需人工重新全量。</Radio><Radio value="CACHE">缓存型——取消任务（CANCEL，切回靠反向重建）</Radio></Space>
      </Radio.Group>
      <Space style={{width:'100%',justifyContent:'space-between'}}>
        <Button danger loading={busy} onClick={()=>guard(()=>api.abortFailover(ticket.id,ticket.version,'operator abort from panel'),true)}>中止工单并尝试恢复任务</Button>
        <Button type="primary" loading={busy} disabled={!(stopWrite&&caughtUp&&(rpoOk||lossAccepted))} onClick={()=>guard(()=>api.pauseForwardFailover(ticket.id,ticket.version,dataClass==='CACHE'))}>拉保险丝（停正向任务）</Button>
      </Space></>}
    {step===2&&<><Alert type="info" showIcon style={{marginBottom:12}} message="正向任务已停，请完成外部切流量" description={ticket.mode==='EMERGENCY'?'紧急切换：保险丝已在发起时拉下，确认域名已切换到新承载集群后落账。':'计划切换：确认域名已切换到新承载集群后落账；落账会终止残余正向任务并翻转承载指针。'}/>
      {!domainLoaded&&<div style={{marginBottom:12,color:'#8c8c8c'}}><Spin size="small"/> 域名指向检测中…</div>}
      {domainLoaded&&domainTag&&<div style={{marginBottom:12}}>域名当前指向:{domainTag}</div>}
      <Checkbox checked={trafficDone} onChange={e=>setTrafficDone(e.target.checked)} style={{marginBottom:16}}>我已完成域名切换并验证业务流量进入新承载集群</Checkbox>
      <Space style={{width:'100%',justifyContent:'space-between'}}>
        {ticket.mode==='PLANNED'&&!ticket.postHoc?<Button danger loading={busy} onClick={()=>guard(()=>api.abortFailover(ticket.id,ticket.version,'operator abort from panel'),true)}>中止并尝试恢复原方向</Button>:<span/>}
        <Button type="primary" loading={busy} disabled={!trafficDone} onClick={()=>guard(()=>api.confirmFailover(ticket.id,ticket.version),true)}>确认切换完成（落账）</Button>
      </Space></>}
    {precheck&&<Descriptions size="small" column={1} style={{marginTop:16}} title="预检快照（提示级，来自同步任务，平台不探测 Redis）" items={[
      {key:'src',label:'数据来源',children:precheck.source||'—'},
      {key:'lt',label:'最近正向任务',children:precheck.latestTask?`#${precheck.latestTask.id} ${precheck.latestTask.status}${precheck.latestTask.lastError?` · ${precheck.latestTask.lastError}`:''}`:'无'}]}/>}
  </Modal>
}

// 事后补登记(§4.4):平台缺席期间外部已完成切换,登记即终态翻指针。
export function RegisterFailoverModal({open,relation,reload,onClose}){
  const [form]=Form.useForm(),[busy,setBusy]=useState(false)
  useEffect(()=>{if(open&&relation)form.resetFields()},[open,relation?.id])
  if(!open||!relation)return null
  const submit=async()=>{try{const v=await form.validateFields();setBusy(true);await api.registerFailover(relation.id,{switchType:v.switchType,switchedAt:v.switchedAt.toISOString(),note:v.note});message.success('补登记完成，承载指针已翻转');onClose();await reload()}catch(e){if(!e.errorFields)message.error(e.message)}finally{setBusy(false)}}
  return <Modal title="补登记外部切换" open={open} onCancel={onClose} onOk={submit} confirmLoading={busy} okText="登记">
    <Alert type="warning" showIcon style={{marginBottom:12}} message="登记即终态：承载指针立即翻转，RPO 记为不可知"/>
    <Form form={form} layout="vertical" initialValues={{switchType:switchTypeFor(relation.activeSide),switchedAt:dayjs()}}>
      <Form.Item name="switchType" label="切换类型" rules={[{required:true}]}><Select options={[{value:'SWITCHOVER',label:switchTypeLabel('SWITCHOVER')},{value:'FAILBACK',label:switchTypeLabel('FAILBACK')}]}/></Form.Item>
      <Form.Item name="switchedAt" label="实际完成切换时刻" rules={[{required:true}]}><DatePicker showTime style={{width:'100%'}}/></Form.Item>
      <Form.Item name="note" label="说明" rules={[{required:true}]}><Input.TextArea rows={2} placeholder="切换经过、原因、证人工单等"/></Form.Item>
    </Form>
  </Modal>
}
