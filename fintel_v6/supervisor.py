"""Foreground supervisor; starts all services using the active single venv."""
import os,sys,time,signal,uuid,subprocess,threading,logging,json,shutil
from .common.settings import ROOT,DATA,MODE,now,log_setup,flag
from .common.db import execute
from .common.infra import wait_ready
from .audit.log import loop,drain
from .audit.summary import monitor,emit
LOG=logging.getLogger(__name__)
def supervise():
    log_setup(); stop=threading.Event()
    for sig in (signal.SIGINT,signal.SIGTERM)+((signal.SIGBREAK,) if hasattr(signal,'SIGBREAK') else ()): signal.signal(sig,lambda *_:stop.set())
    os.environ.setdefault('FINTEL_RUN_ID',uuid.uuid4().hex)
    run=os.environ['FINTEL_RUN_ID']
    if not wait_ready(stop): return
    execute('INSERT INTO pipeline_runs VALUES(%s,%s,%s,NULL,%s)',(run,MODE,now(),'RUNNING'))
    specs={'engine':['-m','fintel_v6.engine'],
           'news':['-m','fintel_v6.common.producer','news'],
           'stock':['-m','fintel_v6.common.producer','stock']}
    preview_only=flag('V6_PREVIEW_ONLY')
    replay_only=flag('V6_REPLAY_ONLY')
    if preview_only and replay_only: raise ValueError('Choose only one diagnostic profile')
    if preview_only:
        specs.pop('engine')
        LOG.warning('PREVIEW ONLY: Spark ETL is not running; Kafka events are retained')
    if replay_only:
        specs.pop('stock'); specs.pop('news')
        LOG.warning('REPLAY ONLY: consume retained Kafka/Delta backlog; no new producer events')
    failed=False
    if os.getenv('V6_SKIP_DASHBOARD','false').lower()!='true':
        specs['dashboard']=['-m','streamlit','run','fintel_v6/dashboard.py','--server.address','127.0.0.1','--server.port',os.getenv('STREAMLIT_PORT','8501'),'--server.headless','true']
    processes={}; retries={}; audit=threading.Thread(target=loop,args=(stop,),daemon=True); audit.start()
    summary=threading.Thread(target=monitor,args=(stop,run),daemon=True); summary.start()
    def launch(name):
        kw={}
        if os.name=='nt': kw['creationflags']=subprocess.CREATE_NEW_PROCESS_GROUP
        else: kw['start_new_session']=True # Ctrl+C goes only to supervisor
        p=subprocess.Popen([sys.executable,*specs[name]],cwd=ROOT,**kw)
        processes[name]=p; LOG.info('START %s pid=%d',name,p.pid)
    def terminate(p):
        if p.poll() is not None:return
        try:
            if os.name=='nt': p.send_signal(signal.CTRL_BREAK_EVENT)
            else: p.terminate()
        except OSError: p.terminate()
    def set_status(status,completed=False):
        execute('UPDATE pipeline_runs SET status=%s, completed_at=CASE WHEN %s THEN now() ELSE NULL END WHERE run_id=%s',(status,completed,run))
    def await_engine():
        if not flag('V6_START_PRODUCERS_AFTER_ENGINE'): return not stop.is_set()
        ready=DATA/'engine-ready.json'
        deadline=time.monotonic()+float(os.getenv('V6_ENGINE_READY_TIMEOUT','240'))
        while not stop.is_set():
            if processes['engine'].poll() is not None or time.monotonic()>=deadline:
                raise RuntimeError('Engine did not become ready before producer startup')
            if ready.exists() and json.loads(ready.read_text()).get('run_id')==run: return True
            stop.wait(.2)
        return False
    def stop_child(name):
        p=processes.get(name)
        if not p: return
        terminate(p)
        try: p.wait(timeout=60 if name=='engine' else 20)
        except subprocess.TimeoutExpired:
            LOG.warning('Graceful stop timed out: %s',name)
            if os.name=='nt': p.kill()
            else:
                try: os.killpg(p.pid,signal.SIGKILL)
                except ProcessLookupError: pass
            p.wait()
        # A dead Python engine can leave Spark JVM children in its session.
        # Clear only the process group we created; never touch Docker services.
        if os.name!='nt':
            try: os.killpg(p.pid,signal.SIGTERM)
            except ProcessLookupError: return
            deadline=time.monotonic()+5
            while time.monotonic()<deadline:
                try: os.killpg(p.pid,0)
                except ProcessLookupError: return
                time.sleep(.1)
            try: os.killpg(p.pid,signal.SIGKILL)
            except ProcessLookupError: pass
    def start_engine():
        (DATA/'engine-ready.json').unlink(missing_ok=True)
        launch('engine')
        return await_engine()
    recovery_limit=max(0,min(1,int(os.getenv('V6_ENGINE_RESTARTS','0'))))
    recoveries=0
    try:
        for name in specs:
            if stop.is_set(): break
            if name=='engine':
                if not start_engine(): break
            else:
                launch(name)
        while not stop.wait(1):
            for name,p in list(processes.items()):
                if p.poll() is not None:
                    if name=='engine':
                        LOG.error('ENGINE EXIT %s; pausing producers',p.returncode)
                        for service in ('news','stock','engine'):
                            stop_child(service)
                            processes.pop(service,None)
                        free=shutil.disk_usage(DATA).free
                        if recoveries<recovery_limit and free>=1024**3 and not stop.is_set():
                            recoveries+=1
                            set_status('RECOVERING')
                            LOG.warning('Bounded engine recovery %d/%d; retained checkpoints',recoveries,recovery_limit)
                            if stop.wait(10): break
                            try:
                                if not start_engine(): break
                                for service in ('news','stock'):
                                    if service in specs: launch(service)
                                set_status('RUNNING')
                                LOG.info('ENGINE RECOVERY COMPLETE')
                                break
                            except Exception:
                                LOG.exception('Engine recovery failed')
                                for service in ('news','stock','engine'):
                                    stop_child(service)
                                    processes.pop(service,None)
                        if stop.is_set(): break
                        failed=True
                        set_status('FAILED',True)
                        LOG.error('ETL stopped. Dashboard remains available for diagnosis if enabled; Ctrl+C to exit.')
                        if 'dashboard' not in specs: stop.set()
                        break
                    retry=retries.setdefault(name,time.monotonic()+5)
                    if time.monotonic()>=retry:
                        LOG.warning('RESTART %s previous exit=%s',name,p.returncode)
                        launch(name); retries.pop(name,None)
    except Exception:
        failed=True
        LOG.exception('Supervisor startup/runtime failure')
        raise
    finally:
        stop.set()
        for name in ('news','stock','engine','dashboard'):
            stop_child(name)
        summary.join(timeout=5)
        audit.join(timeout=5)
        try:
            while drain(): pass
            execute('UPDATE pipeline_runs SET completed_at=now(),status=%s WHERE run_id=%s',('FAILED' if failed else 'STOPPED',run))
            emit(run)
        except Exception: LOG.exception('Final audit sync failed; spool retained')
    if failed: raise SystemExit(1)

def main():
    if os.name == 'nt':
        supervise()
        return
    import fcntl
    with (DATA/'supervisor.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('A V6 supervisor already holds the lock for this data directory')
        supervise()

if __name__=='__main__': main()
