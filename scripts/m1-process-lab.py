"""Local single-host M1 smoke, synthetic data and disposable loopback processes only."""
from base64 import b64encode
from contextlib import ExitStack
from http.cookiejar import CookieJar
import argparse
import json
import os
from pathlib import Path
import re
import signal
import socket
import secrets
import subprocess
import tempfile
import time
from urllib.request import build_opener, HTTPCookieProcessor, ProxyHandler, Request
from urllib.error import HTTPError, URLError
import yaml
from reliability import ROOT, HOST, port, child, ready


def check(value, label):
    if not value:
        raise RuntimeError(label)


def wait(fn, label, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = fn()
            if result:
                return result
        except (URLError, ConnectionError):
            pass
        time.sleep(.3)
    raise TimeoutError(label)


def lab(tmp, stack, options):
    cluster=options.cluster
    env = {'PATH': os.environ['PATH'], 'HOME': str(tmp)}
    dbport, apiport = port(), port()
    password, workerpass, initial = [secrets.token_hex(20) for _ in range(3)]
    key = b64encode(secrets.token_bytes(32)).decode()
    db = tmp / 'mysql'
    db.mkdir()
    init = db / 'accounts.sql'
    init.write_text("ALTER USER 'root'@'localhost' ACCOUNT LOCK;\n"
                    f"CREATE USER 'lab'@'127.0.0.1' IDENTIFIED BY '{password}';\n"
                    f"CREATE USER 'redis_ops_worker'@'127.0.0.1' IDENTIFIED BY '{workerpass}';\n"
                    "GRANT ALL ON redis_governance.* TO 'lab'@'127.0.0.1' WITH GRANT OPTION;\n")
    base = ['mysqld','--no-defaults','--datadir='+str(db/'data'),'--secure-file-priv=NULL',
            '--skip-log-bin','--innodb-buffer-pool-size=96M']
    subprocess.run(base+['--initialize-insecure'],cwd=db,env=env,check=True,capture_output=True)
    mysql = stack.enter_context(child(base+['--mysqlx=OFF','--skip-name-resolve','--bind-address='+HOST,
        '--port='+str(dbport),'--socket='+str(db/'db.sock'),'--pid-file='+str(db/'db.pid'),'--init-file='+str(init)],db,env))
    ready(mysql,lambda:'ready for connections' in (db/'process.log').read_text(errors='replace'))
    init.unlink()

    def sql(statement):
        check(mysql.poll() is None,'mysql exited')
        return subprocess.run(['mysql','--no-defaults','--protocol=TCP','-h',HOST,'-P',str(dbport),'-ulab','-BN'],
            input=statement,text=True,check=True,stdout=subprocess.PIPE,env=dict(env,MYSQL_PWD=password)).stdout.strip()

    ddl = ROOT/'redis-ops-platform/sql'
    def query(q):
        return sql('USE redis_governance; '+q)

    def redis(label, clustered=False):
        folder = tmp/label
        folder.mkdir()
        p=port()
        extra=[]
        if clustered:
            extra=['--cluster-enabled','yes','--cluster-port',str(port()),'--cluster-node-timeout','3000']
        server=stack.enter_context(child(['redis-server','--bind',HOST,'--port',str(p),'--save','','--appendonly','no',
            '--repl-diskless-sync-delay','0','--repl-backlog-size','16mb','--maxmemory','96mb','--maxmemory-policy','noeviction']+extra,folder,env))
        def cli(*args):
            check(server.poll() is None,'redis exited')
            return subprocess.run(['redis-cli','-e','--raw','-h',HOST,'-p',str(p),*args],env=env,check=True,
                                  text=True,capture_output=True,timeout=5).stdout.strip()
        ready(server,lambda:'Ready to accept connections' in (folder/'process.log').read_text())
        check(f'process_id:{server.pid}' in cli('INFO','server').splitlines(),'foreign Redis')
        check(cli('DBSIZE')=='0','expected empty Redis')
        return p,cli

    pairs={mode:(redis('src-'+mode),redis('dst-'+mode)) for mode in ('SPOOL','MEMORY','HYBRID')}
    legacy_src,_=redis('legacy-src')
    legacy_dst,legacy=redis('legacy-dst')
    legacy('SET','m1-sentinel','retain')
    # Pause the historical upgrade at V51, before the real marker backfill.
    sql(subprocess.check_output(['git','-C',ROOT,'show','da4d69de02a1cbd097cab727b13a0bfabfc08575:redis-ops-platform/sql/latest/redis-governance-init.sql'],text=True))
    for version in range(38,57):
        if version==52 and not options.prior:
            query(f"""
            INSERT INTO redis_cluster(id,name,environment,owner,mode,endpoint,redis_version) VALUES
            (1,'old-source','test','lab','STANDALONE','127.0.0.1:{legacy_src}','7.4'),
            (2,'old-target','test','lab','STANDALONE','127.0.0.1:{legacy_dst}','7.4');
            INSERT INTO sync_task(id,task_no,source_cluster_id,target_cluster_id,purpose,sync_mode,status,
                include_patterns_json,exclude_patterns_json,command_policy_json,desired_action,reset_mode,
                full_sync_epoch,write_fenced) VALUES
                (1,'old-start',1,2,'ADHOC','FULL_AND_INCREMENTAL','STARTING','["*"]','[]','{{}}','START','FLUSH','old-epoch',1);
            INSERT INTO sync_runtime(task_id,runtime_id,phase,lease_owner,lease_until)
                VALUES (1,UUID(),'STARTING','old',NOW(3)-INTERVAL 60 SECOND);
            INSERT INTO sync_precheck_report(task_id,status,report_json,checked_at,valid_until)
                VALUES(1,'PASSED','{{}}',NOW(3),DATE_ADD(NOW(3),INTERVAL 10 MINUTE));
            """)
        if version==56:
            query("INSERT INTO cleanup_governance_task(task_no,cluster_id,database_no,impact_limit,status,approval_status,unknown_count,version) VALUES ('approved',2,0,10,'APPROVED','APPROVED',0,4)")
        migration,=(ROOT/'redis-ops-platform/bootstrap/src/main/resources/db/migration').glob(f'V{version}__*.sql')
        query(migration.read_text())
    if not options.prior:
        check(query('SELECT flush_started_epoch FROM sync_runtime WHERE task_id=1')=='old-epoch','marker')
    sql((ddl/'10-worker-grants.sql.template').read_text().replace('REPLACE_WORKER_HOST',HOST))
    if 'M1_UNPACKED' not in os.environ:
        jar,=(ROOT/'redis-ops-platform/bootstrap/target').glob('*.jar')
        wjar,=(ROOT/'redis-ops-sync-worker/sync-service/target').glob('*.jar')
    else:
        release=Path(os.environ['M1_UNPACKED'])
        jar,wjar=release/'app/platform.jar',release/'app/sync-worker.jar'
    url=f'jdbc:mysql://{HOST}:{dbport}/redis_governance?allowPublicKeyRetrieval=true&useSSL=false'
    client=build_opener(ProxyHandler({}),HTTPCookieProcessor(CookieJar()))
    def get(p,path):
        return client.open(f'http://{HOST}:{p}/actuator/'+path,timeout=5).read()

    def boot(name,p,file,settings):
        folder=tmp/name
        (folder/'config').mkdir(parents=True)
        settings.setdefault('server',{}).update(address=HOST,port=p)
        (folder/'config/application.yml').write_text(yaml.safe_dump(settings))
        proc=stack.enter_context(child(['java','-Xmx512m','-XX:ActiveProcessorCount=2','-jar',str(file)],folder,env))
        def health():
            check(proc.poll() is None,'JVM exited '+name)
            return json.loads(get(p,'health'))['status']=='UP'
        wait(health,name)
        return proc

    platform_config={'spring':{'datasource':{'url':url,'username':'lab','password':password}},
        'identity':{'cookie-secure':False,'bootstrap':{'password':initial}},'collector':{'enabled':False},
        'redis-ops':{'credential':{'keys':'v1:'+key}}}
    prior_task=None
    if options.prior:
        root=options.prior.resolve()
        check(subprocess.check_output(['git','-C',root,'rev-parse','HEAD'],text=True).strip()==
              'da4d69de02a1cbd097cab727b13a0bfabfc08575','wrong old worktree')
        prior_jar,=(root/'redis-ops-platform/bootstrap/target').glob('*.jar')
        prior_worker,=(root/'redis-ops-sync-worker/sync-service/target').glob('*.jar')
        previous=boot('prior-platform',apiport,prior_jar,platform_config)
    else:
        boot('platform',apiport,jar,platform_config)


    def api(path,body=None,version=None):
        headers={}
        if body is not None:
            token=api('auth/csrf')
            headers={token['headerName']:token['token'],'Content-Type':'application/json','Idempotency-Key':secrets.token_hex(16)}
            if version is not None:
                headers['If-Match']=str(version)
        req=Request(f'http://{HOST}:{apiport}/api/v1/'+path,None if body is None else json.dumps(body).encode(),headers)
        try:
            return json.load(client.open(req,timeout=12)).get('data')
        except HTTPError as e:
            raise RuntimeError((path,e.code,json.loads(e.read()).get('code'))) from None

    wait(lambda:query('SELECT COUNT(*) FROM platform_user')=='1','bootstrap admin')
    login=api('auth/login',dict(username='admin',password=initial))
    new=secrets.token_hex(20)
    api('auth/password',dict(oldPassword=initial,newPassword=new),login['version'])
    api('auth/login',dict(username='admin',password=new))
    region=api('regions',dict(code='lab',name='lab',status='ACTIVE'))
    idc=api('idcs',dict(regionId=region['id'],code='lab',name='lab',status='ACTIVE'))
    def asset(name,p):
        return api('clusters',dict(name=name,environment='test',businessLine='lab',owner='lab',mode='CLUSTER' if cluster and name.startswith('src-') else 'STANDALONE',
            endpoint=f'{HOST}:{p}',redisVersion='7.4',idcId=idc['id'],status='ACTIVE',authEnabled=False))['id']
    if options.prior:
        old_cfg=yaml.safe_load((root/'redis-ops-sync-worker/deploy/config/application.yml.example').read_text())
        old_cfg['spring']['datasource'].update(url=url,password=workerpass)
        old_cfg['redis-ops']['credential']['keys']='v1:'+key
        old_cfg['sync']['engine'].update({'instance-id':'prior','data-dir':str(tmp/'prior/spool')})
        old_worker=boot('prior',port(),prior_worker,old_cfg)
        wait(lambda:query("SELECT COUNT(*) FROM sync_worker_registry WHERE instance_name='prior'")=='1','prior heartbeat')
        (src,_),(dst,_)=pairs['SPOOL']
        a,b=asset('src-SPOOL',src),asset('dst-SPOOL',dst)
        prior_task=api('sync-tasks',dict(sourceClusterId=a,targetClusterId=b,sourceDb=0,targetDb=0,
            purpose='ADHOC',includePatterns=['m1-SPOOL'],spoolLimitBytes=536870912))
        check(prior_task['bufferMode']=='SPOOL','old default')
        previous.terminate()
        previous.wait(timeout=45)
        check(query("SELECT COUNT(*) FROM sync_runtime WHERE lease_until>=NOW(3)")=='0','active prior lease')
        old_worker.terminate()
        old_worker.wait(timeout=45)
        wait(lambda:query("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE USER='lab' AND ID<>CONNECTION_ID()")=='0','platform drain')
        for _,cli in pairs['SPOOL']:
            check(len(cli('CLIENT','LIST').splitlines())==1,'old Redis clients')
        print('LAB prior SPOOL draft, stopped prior JVMs, no active lease or old Redis clients',flush=True)
        client=build_opener(ProxyHandler({}),HTTPCookieProcessor(CookieJar()))
        # Exercise the actual retired false property from the pre-integration YAML.
        old_yaml=subprocess.check_output(['git','-C',ROOT,'show',
            'b6cdd0dec33ad8d539c4799f485eb02ddfa30319:redis-ops-platform/bootstrap/src/main/resources/application.yml'],text=True)
        retired,=re.findall(r'^  ([-a-z]*hybrid[-a-z]*): .*:false.*$',old_yaml,re.M)
        platform_config['sync']={retired:False}
        boot('platform',apiport,jar,platform_config)
        api('auth/login',dict(username='admin',password=new))
        prior_task=api('sync-tasks/'+str(prior_task['id']))['task']
        check(prior_task['bufferMode']=='SPOOL','upgraded default')
    try:
        api('cleanup-governance-tasks/1/start',dict(mode='KEY_NAME',acceptedRisk='DELETE_CHANGED_OR_RECREATED_V1'),4)
    except RuntimeError as exc:
        check(exc.args[0][1:]==(400,'CLEANUP_IDENTITY_UNAVAILABLE'),exc.args)
        print('LAB V55 approval denied',flush=True)
    else:
        raise AssertionError('historical approval unexpectedly authorized')
    modes=api('sync-buffer-modes')
    check(modes==['SPOOL','MEMORY','HYBRID'],'three options')
    print('LAB authenticated three modes',flush=True)
    def launch(name):
        p=port()
        cfg=yaml.safe_load((ROOT/'redis-ops-sync-worker/deploy/config/application.yml.example').read_text())
        cfg['spring']['datasource'].update(url=url,password=workerpass)
        cfg['redis-ops']['credential']['keys']='v1:'+key
        cfg['sync']['engine'].update({'max-concurrent-tasks':3,'instance-id':name,'data-dir':str(tmp/name/'spool'),
            'heartbeat-interval-ms':1000,'lease-seconds':12,'lease-renew-interval-ms':2000})
        proc=boot(name,p,wjar,cfg)
        check(b'jvm_' in get(p,'prometheus') and json.loads(get(p,'workerload'))['heapMaxBytes']>0,'management')
        wait(lambda:query(f"SELECT COUNT(*) FROM sync_worker_registry WHERE instance_name='{name}'")=='1','heartbeat')
        # Isolated loopback alias, never use a non-loopback auto-discovered address.
        query(f"INSERT INTO sync_worker_registry(instance_name,worker_ip,worker_port,heartbeat_at) VALUES('probe','127.0.0.1',{p},NOW(3))")
        load=api('sync-workers/probe/load')
        check(load['instanceName']==name and load['heapMaxBytes']>0,'authenticated worker load')
        query("DELETE FROM sync_worker_registry WHERE instance_name='probe'")
        print('LAB management OK',name,flush=True)
        return proc

    if not options.prior:
        monitor=stack.enter_context(socket.create_connection((HOST,legacy_dst),timeout=5))
        wire=stack.enter_context(monitor.makefile('rb'))
        monitor.sendall(b'MONITOR\r\n')
        check(wire.readline()==b'+OK\r\n','monitor')
    owner=launch('first')
    if not options.prior:
        wait(lambda:query("SELECT status FROM sync_task WHERE id=1") in ('FAILED','BLOCKED'),'legacy decision',30)
        check(legacy('GET','m1-sentinel')=='retain' and 'cmdstat_flushdb:' not in legacy('INFO','commandstats'),'reset replay')
        check(query("SELECT last_error LIKE '%FLUSHDB%' FROM sync_task WHERE id=1")=='1','legacy reason')
        legacy('ECHO','m1-end')
        seen=0
        for _ in range(5000):
            line=wire.readline().upper()
            check(line and b'"FLUSHDB"' not in line,'unexpected reset or missing monitor')
            seen+=int(b'"DBSIZE"' in line)
            if b'"M1-END"' in line:
                break
        else:
            raise AssertionError('monitor barrier missing')
        print('LAB wire DBSIZE',seen,'FLUSHDB=0',flush=True)
        print('LAB V52 legacy',query("SELECT status,COALESCE(last_error LIKE '%FLUSHDB%',0) FROM sync_task WHERE id=1"),'DBSIZE', 'cmdstat_dbsize:' in legacy('INFO','commandstats'),'FLUSHDB=0',flush=True)
    if cluster:
        nodes=[redis('node'+str(i),True) for i in range(6)]
        subprocess.run(['redis-cli','--cluster','create',*[f'{HOST}:{p}' for p,c in nodes],
                        '--cluster-replicas','1','--cluster-yes'],env=env,check=True,capture_output=True,timeout=60)
        wait(lambda:all('cluster_state:ok' in c('CLUSTER','INFO') for _,c in nodes),'cluster')
        seed=nodes[0][1]
        name='m1-HYBRID'
        slot=int(seed('CLUSTER','KEYSLOT',name))
        def topology():
            return {int(row.split()[1].split('@')[0].split(':')[1]):row.split()
                    for row in seed('CLUSTER','NODES').splitlines()}
        def owns(row):
            for r in row[8:]:
                if int(r.split('-')[0])<=slot<=int(r.split('-')[-1]):
                    return True
            return False
        wait(lambda:sum(row[3]!='-' for row in topology().values())==3,'replica assignments')
        rows=topology()
        src,source=next((p,c) for p,c in nodes if owns(rows[p]))
        new,replica=next((p,c) for p,c in nodes if rows[p][3]==rows[src][0])
        wait(lambda:'master_link_status:up' in replica('INFO','replication'),'replica link')
        pairs['HYBRID']=((src,source),pairs['HYBRID'][1])
        modes=['HYBRID']
    ids=[]
    for mode in modes:
        (src,source),(dst,target)=pairs[mode]
        keyname='m1-'+mode
        source('SET',keyname,'10','EX','1800')
        if prior_task and mode=='SPOOL':
            task=prior_task
        else:
            a,b=asset('src-'+mode,src),asset('dst-'+mode,dst)
            task=api('sync-tasks',dict(sourceClusterId=a,targetClusterId=b,sourceDb=0,targetDb=0,purpose='ADHOC',
                includePatterns=[keyname],bufferMode=mode,spoolLimitBytes=536870912))
        n=task['id']
        ids.append(n)
        path='sync-tasks/'+str(n)
        api(path+'/prechecks',dict(resetMode='PRESERVE'),task['version'])
        def status(expected):
            t=api(path)['task']
            if t['status'] in ['FAILED','BLOCKED']:
                print('LAB failed checks',query(f"SELECT JSON_EXTRACT(report_json,'$.checks[*].status') FROM sync_precheck_report WHERE task_id={n}"))
            check(t['status'] not in ['FAILED','BLOCKED'],(mode,t['status'],t.get('blockedReason')))
            return t if t['status'] in expected else None
        latest=wait(lambda:status(['READY']),'precheck')
        api(path+'/start',dict(writeFenced=True,resetMode='PRESERVE'),latest['version'])
        wait(lambda:status(['CAUGHT_UP','INCR_SYNCING']),'full')
        source('INCR',keyname)
        wait(lambda:target('GET',keyname)=='11','initial write')
        print('LAB full+incr',mode,flush=True)
    if cluster:
        start=time.monotonic()
        check(replica('CLUSTER','FAILOVER')=='OK','failover')
        wait(lambda:'role:master' in replica('INFO','replication') and
             'role:slave' in source('INFO','replication') and owns(topology()[new]),'promotion')
        check(replica('INCR',name)=='12','promoted INCR')
        def read():
            state=query(f'SELECT status,blocked_reason FROM sync_task WHERE id={n}')
            check(not state.startswith(('BLOCKED','FAILED')),state)
            return target('GET',name)=='12'
        wait(read,'same slots',90)
        check(source('PING')=='PONG' and abs(int(replica('PTTL',name))-int(target('PTTL',name)))<1000,'old master/TTL')
        print('LAB promoted continuous, old PONG, target=12, elapsed',time.monotonic()-start,flush=True)
        if options.gap:
            owner.kill()
            owner.wait()
            def field(group,field):
                return int(re.search(field+r':(\d+)',replica('INFO',group))[1])
            first_full=field('stats','sync_full')
            previous=field('replication','master_repl_offset')
            replica('CONFIG','SET','repl-backlog-size','65536')
            for _ in range(128):
                check(replica('SET',name,'x'*8192)=='OK','gap seed')
            wait(lambda:field('replication','repl_backlog_first_byte_offset')>previous+1,'backlog gap')
            print('LAB gap old offset',previous,'first',field('replication','repl_backlog_first_byte_offset'),flush=True)
            launch('second')
            state=wait(lambda:query(f"SELECT blocked_reason FROM sync_task WHERE id={n} AND status='BLOCKED'"),'gap',90)
            check(state=='BLOCKED_REQUIRES_FULL_RESYNC',state)
            check(field('stats','sync_full')==first_full and target('GET',name)=='12' and
                  'cmdstat_flushdb:' not in target('INFO','commandstats'),'unexpected replay')
            print('LAB missing history',state,'no fresh full',flush=True)
            return
        masters=[(p,c) for p,c in nodes if 'role:master' in c('INFO','replication')]
        other,receiver=next((p,c) for p,c in masters if p!=new)
        empty=int(topology()[new][8].split('-')[-1])
        if empty==slot:
            empty-=1
        check(replica('CLUSTER','COUNTKEYSINSLOT',str(empty))=='0','empty slot')
        for p,c in sorted(masters,key=lambda pair:pair[0]!=other):
            check(c('CLUSTER','SETSLOT',str(empty),'NODE',rows[other][0])=='OK','move empty slot')
        state=wait(lambda:query(f"SELECT blocked_reason FROM sync_task WHERE id={n} AND status='BLOCKED'"),'block',90)
        check(state=='BLOCKED_CLUSTER_TOPOLOGY_CHANGED',state)
        check(target('GET',name)=='12' and 'cmdstat_flushdb:' not in target('INFO','commandstats'),'target')
        print('LAB changed slot',state,flush=True)
        return
    if options.prior:
        return
    owner.kill()
    owner.wait()
    for mode in modes:
        pairs[mode][0][1]('INCR','m1-'+mode)
    launch('second')
    for n,mode in zip(ids,modes):
        (_,source),(_,target)=pairs[mode]
        name='m1-'+mode
        wait(lambda:target('GET',name)=='12','recovery '+mode)
        check(abs(int(target('PTTL',name))-int(source('PTTL',name)))<1000,'ttl drift')
        row=query(f"SELECT fencing_generation,lease_owner LIKE 'second-%' FROM sync_runtime WHERE task_id={n}")
        check(row=='2\t1','new owner')
        print('LAB takeover',mode,'generation=2 value=12 TTL drift <1s',flush=True)
        check('cmdstat_flushdb:' not in target('INFO','commandstats'),'unexpected flush')


    # Fixed count and bounded memory. Count server replies and writes independently.
    def drive(inputs, rounds):
        with ExitStack() as sockets:
            streams=[]
            for mode,(p,cli) in inputs.items():
                conn=sockets.enter_context(socket.create_connection((HOST,p),timeout=3))
                streams.append((conn,sockets.enter_context(conn.makefile('rb')),
                                ('INCR m1-'+mode+'\r\n').encode()*10))
            start=time.monotonic()
            for i in range(rounds):
                for conn,stream,batch in streams:
                    conn.sendall(batch)
                    for j in range(10):
                        check(stream.readline()==f':{13+i*10+j}\r\n'.encode(),'source ACK')
                time.sleep(max(0,start+(i+1)/50-time.monotonic()))
            return time.monotonic()-start

    p,cal=redis('calibration')
    cal('SET','m1-cal','12')
    print('LAB source only 1500 ACK seconds',drive({'cal':(p,cal)},150),flush=True)
    def commands(cli):
        return int(re.search('cmdstat_incr:calls=(\\d+)',cli('INFO','commandstats'))[1])
    def full(cli):
        return int(re.search('sync_full:(\\d+)',cli('INFO','stats'))[1])
    def snapshot():
        return query('SELECT task_id,received_offset,applied_offset FROM sync_channel_checkpoint ORDER BY task_id')
    before=[commands(pairs[m][1][1]) for m in modes]
    for m in modes:
        check(full(pairs[m][0][1])==1,'duplicate full')
    print('LAB checkpoint before',snapshot(),flush=True)
    # Redis queues writes for two seconds while keeping reads available.
    pairs['HYBRID'][1][1]('CLIENT','PAUSE','2000','WRITE')
    writes=options.seconds*500
    duration=drive({m:pairs[m][0] for m in modes},writes//10)
    end=time.monotonic()
    print('LAB three sources ACK each',writes,'seconds',duration,'checkpoint',snapshot(),flush=True)
    for m,count in zip(modes,before):
        target=pairs[m][1][1]
        wait(lambda:target('GET','m1-'+m)==str(writes+12),'drain '+m)
        check(commands(target)-count==writes,'incr count '+m)
        print('LAB target',m,'INCR',writes,'drain observed by',time.monotonic()-end,flush=True)
    mysql.send_signal(signal.SIGSTOP)
    try:
        time.sleep(16)
        for m in modes:
            pairs[m][0][1]('INCR','m1-'+m)
        time.sleep(2)
        for m in modes:
            check(pairs[m][1][1]('GET','m1-'+m)==str(writes+12),'expired owner applied '+m)
        print('LAB DB stopped 18s, no expired writes',flush=True)
    finally:
        mysql.send_signal(signal.SIGCONT)
    for m in modes:
        (_,src),(_,dst)=pairs[m]
        wait(lambda:dst('GET','m1-'+m)==str(writes+13),'DB restore '+m,90)
        check(full(src)==1 and 'cmdstat_flushdb:' not in dst('INFO','commandstats'),'unexpected full or reset')
        check(abs(int(dst('PTTL','m1-'+m))-int(src('PTTL','m1-'+m)))<1000,'ttl drift')
        print('LAB DB recovery',m,writes+13,'single full',flush=True)
    print('LAB final',snapshot(),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--seconds',type=int,choices=(30,120),default=30)
    parser.add_argument('--cluster',action='store_true')
    parser.add_argument('--gap',action='store_true')
    parser.add_argument('--prior',type=Path)
    args=parser.parse_args()
    if args.prior and args.cluster:
        parser.error('use separate upgrade and cluster fixtures')
    if args.gap and not args.cluster:
        parser.error('--gap requires --cluster')
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        try:
            lab(Path(tmp),stack,args)
        except Exception:
            for f in Path(tmp).glob('*/process.log'):
                lines=f.read_text(errors='replace').splitlines()
                print(f.parent.name, [l.split("Exception:")[0][-85:] for l in lines if "Exception:" in l][-5:])
            raise
