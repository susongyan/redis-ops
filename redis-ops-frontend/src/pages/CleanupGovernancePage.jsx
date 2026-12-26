import {byName, authorized, strictWarning, nameWarning, nameConsent} from '../cleanupMode.js'
import GovernanceTaskDrawer from '../components/GovernanceTaskDrawer.jsx'
import GovernancePreflightActions from '../components/GovernancePreflightActions.jsx'
import {useCallback,useEffect,useMemo,useState} from 'react'
import {Alert,Button,Form,Input,InputNumber,Modal,Select,Space,Table,Tag,message} from 'antd'
import {PlusOutlined} from '@ant-design/icons'
import {api} from '../api.js'

const colors={CREATED:'default',DRY_RUN_PAUSED:'orange',DRY_RUN:'processing',AWAITING_APPROVAL:'gold',APPROVED:'blue',RUNNING:'processing',PAUSED:'orange',COMPLETED:'success',CANCELLED:'default',FAILED:'error'}
const labels={CREATED:'待预检',DRY_RUN_PAUSED:'预检已暂停',DRY_RUN:'Dry Run 中',AWAITING_APPROVAL:'待审批',APPROVED:'已审批',RUNNING:'执行中',PAUSED:'已暂停',COMPLETED:'已完成',CANCELLED:'已取消',FAILED:'失败'}
const terminal=['COMPLETED','CANCELLED','FAILED']
export default function CleanupGovernancePage(){
  const [tasks,setTasks]=useState([]),[clusters,setClusters]=useState([]),[detail,setDetail]=useState(),[open,setOpen]=useState(false),[approval,setApproval]=useState(),[form]=Form.useForm(),[approvalForm]=Form.useForm()
  const selectedClusterId=Form.useWatch('clusterId',form),selectedCluster=useMemo(()=>clusters.find(x=>x.id===selectedClusterId),[clusters,selectedClusterId])
  const load=useCallback(async()=>{const [t,c]=await Promise.allSettled([api.cleanupGovernanceTasks(),api.clusters({size:200})]);if(t.status==='fulfilled')setTasks(t.value||[]);if(c.status==='fulfilled')setClusters(c.value.items||[])},[])
  const refresh=useCallback(async id=>{try{setDetail(await api.cleanupGovernanceTask(id))}catch(e){message.error(e.message)}},[])
  useEffect(()=>{load();const timer=setInterval(load,5000);return()=>clearInterval(timer)},[load])
  useEffect(()=>{const id=detail?.task?.id,status=detail?.task?.status;if(!id||terminal.includes(status)||status==='PAUSED')return;// 活动态 2s 轮询，与风扫/校验进度体验对齐
  const timer=setInterval(()=>refresh(id),2000);return()=>clearInterval(timer)},[detail?.task?.id,detail?.task?.status,refresh])
  const act=async(fn,id)=>{try{await fn();message.success('操作已提交');await Promise.all([load(),refresh(id)])}catch(e){message.error(e.message)}}
  const actions = task => {
    if (['CREATED','DRY_RUN','DRY_RUN_PAUSED','FAILED'].includes(task.status))
      return <GovernancePreflightActions key={task.id} task={task} kind="cleanup" onChanged={id=>Promise.all([load(),refresh(id)])}/>
    const cancel = <Button danger size="small" onClick={()=>act(()=>api.cancelCleanupGovernance(task.id,task.version),task.id)}>取消任务</Button>
    if (task.status === 'RUNNING') return <Space><Button size="small" onClick={()=>act(()=>api.pauseCleanupGovernance(task.id,task.version),task.id)}>暂停</Button>{cancel}</Space>
    if (task.status === 'AWAITING_APPROVAL' && byName(task))
      return <Button size="small" type="primary" onClick={()=>{approvalForm.resetFields();setApproval(task)}}>审批</Button>
    if (['APPROVED','PAUSED'].includes(task.status) && authorized(task)) {
      const label = task.status === 'PAUSED' ? '恢复' : '开始执行'
      return <Space><Button size="small" danger type="primary" onClick={()=>Modal.confirm({
        title:label+'按名清理 · '+task.taskNo,content:nameWarning,okText:'接受风险并执行',cancelText:'返回',
        onOk:()=>act(()=>api.startCleanupGovernance(task.id,task.version,nameConsent(task)),task.id)
      })}>{label}</Button>{cancel}</Space>
    }
    return terminal.includes(task.status) ? null : cancel
  }
  return <><div className="toolbar"><Button type="primary" icon={<PlusOutlined/>} onClick={()=>{form.resetFields();form.setFieldsValue({mode:"STRICT",databaseNo:0,includePattern:'*',impactLimit:1000,scanRatePerSecond:5000});setOpen(true)}}>新建清理任务</Button></div><Alert type="warning" showIcon message="高风险操作" description="默认严格保护。仅按 Key 名模式可授权删除或明确跳过预检。扫描后修改或同名重建的数据仍可能被删除。"/><Table rowKey="id" dataSource={tasks} scroll={{x:1100}} columns={[{title:'任务',dataIndex:'taskNo',render:(v,row)=><Button type="link" onClick={()=>refresh(row.id)}>{v}</Button>},{title:'集群',dataIndex:'clusterId',render:v=>clusters.find(x=>x.id===v)?.name||`#${v}`},{title:'模式',render:(_,t)=>byName(t)?'按 Key 名':'严格保护'},{title:'范围',dataIndex:'includePattern'},{title:'影响上限',dataIndex:'impactLimit'},{title:'状态',dataIndex:'status',render:v=><Tag color={colors[v]}>{labels[v]||v}</Tag>},{title:'审批',render:(_,t)=>authorized(t)?'已授权':t.approvalStatus==='APPROVED'?'历史审批无写权限':'未授权'}]} pagination={false}/>
    <GovernanceTaskDrawer detail={detail} clusters={clusters} kind="cleanup" actions={actions} onClose={()=>setDetail(null)}/>
    <Modal open={open} title="新建数据清理任务" footer={null} onCancel={()=>setOpen(false)} destroyOnHidden><Form form={form} layout="vertical" onFinish={async values=>{try{await api.createCleanupGovernanceTask(values);message.success('任务已创建，可运行只读预检');setOpen(false);form.resetFields();load()}catch(e){message.error(e.message)}}}><Form.Item name="mode" label="清理模式（创建后不可修改）" rules={[{required:true}]}>
      <Select options={[{value:'STRICT',label:'严格保护（默认，仅预检）'},{value:'KEY_NAME',label:'按 Key 名清理（高风险）'}]}/>
    </Form.Item>
    <Form.Item noStyle shouldUpdate>{()=> <Alert type="warning" showIcon message={byName(form.getFieldsValue())?nameWarning:strictWarning}/>}</Form.Item>
    <Form.Item name="clusterId" label="集群" rules={[{required:true}]}><Select showSearch optionFilterProp="label" onChange={()=>form.setFieldValue('databaseNo',0)} options={clusters.map(x=>({value:x.id,label:`${x.name} · ${x.mode} · ${x.environment}`}))}/></Form.Item><Form.Item name="databaseNo" label="数据库"><InputNumber min={0} max={15} disabled={selectedCluster?.mode==='CLUSTER'} style={{width:'100%'}}/></Form.Item><Form.Item name="includePattern" label="Key Pattern" rules={[{required:true}]}><Input placeholder="例如 temp:*"/></Form.Item><Form.Item name="impactLimit" label="影响上限（Key 数）" rules={[{required:true}]}><InputNumber min={1} max={10000000} style={{width:'100%'}}/></Form.Item><Form.Item name="scanRatePerSecond" label="扫描/执行速率（Key/s）" rules={[{required:true}]}><InputNumber min={1} max={100000} style={{width:'100%'}}/></Form.Item><Alert type="info" showIcon message="创建阶段不会删除数据"/><Form.Item style={{margin:'16px 0 0',textAlign:'right'}}><Space><Button onClick={()=>setOpen(false)}>取消</Button><Button type="primary" htmlType="submit">创建任务</Button></Space></Form.Item></Form></Modal>
    <Modal open={!!approval} title={'按名清理审批 · '+(approval?.taskNo||'')} okText="接受风险并审批" onCancel={()=>setApproval(null)} onOk={async()=>{try{const note=await approvalForm.validateFields();await act(()=>api.approveCleanupGovernance(approval.id,approval.version,note.note,nameConsent(approval)),approval.id);setApproval(null);approvalForm.resetFields()}catch(e){message.error(e.message)}}}><Alert type="warning" showIcon message={nameWarning}/><Form form={approvalForm} layout="vertical"><Form.Item name="note" label="审批说明" rules={[{required:true,message:'请填写审批说明'}]}><Input.TextArea rows={4} placeholder="填写变更单号、业务确认和影响范围"/></Form.Item></Form></Modal>
  </>
}
