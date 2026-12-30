import sys,subprocess as sp,socket,json,struct,time,contextlib,select,os
from pathlib import Path
folder=Path("build")/sys.argv[1]
exe=str(folder/"multi_partition_detector")
def worker(*args):
    p=sp.Popen([exe,*map(str,args),'--ponymaxthreads=1'],stdout=sp.PIPE,stderr=sp.PIPE,bufsize=0)
    stack.callback(p.wait,5)
    stack.callback(p.kill)
    return p
def read(p,prefix):
    assert select.select([p.stdout],[],[],10)[0],prefix
    s=p.stdout.readline().decode().rstrip()
    while prefix=="listening " and s.startswith(("loaded ","layout ")):
        assert select.select([p.stdout],[],[],10)[0]
        s=p.stdout.readline().decode().rstrip()
    assert s.startswith(prefix), (s,prefix,p.poll(),p.stderr.read() if p.poll()!=None else '')
    return int(s.split()[-1]) if prefix!='ready' else None
def bind():
    s=stack.enter_context(socket.socket())
    s.settimeout(8)
    s.bind(('127.0.0.1',0))
    s.listen()
    return s,s.getsockname()[1]
def connect(port):
    return stack.enter_context(socket.create_connection(('127.0.0.1',port),9))
def exact(sock,n):
    buf=b""
    while len(buf)<n:
        more=sock.recv(n-len(buf))
        assert more,buf
        buf+=more
    return buf
def allbytes(s):
    out=b''
    while x:=s.recv(4096): out+=x
    return out
def frame(key,n):
    return struct.pack('>IQ',len(key)+8,n)+key
import tempfile
def packet(data):return struct.pack('>I',len(data))+data
def receive(sock):
    size,=struct.unpack('>I',exact(sock,4))
    assert 0<size<=8192,size
    return exact(sock,size)
records=[]
expect=[]
def verify(out,start,stop):
    for index in range(start,stop):
        data=receive(out)
        lengths[index]=4+len(data)
        row=json.loads(data)
        stamp=row.pop('ts')
        assert stamp.isascii() and stamp.isdigit() and int(stamp)>0
        assert row==expect[index],(index,row,expect[index])
def fixture(keys):
    records.clear()
    expect.clear()
    counts={}
    for key in keys:
        n=counts.get(key,0)+1
        counts[key]=n
        records.append(struct.pack('>Q',n)+key.encode())
        expect.append(dict(key=key,value=[max(0,i) for i in range(n-3,n+1)],trace='.TraceID-1.TraceWindow-1'))
    source.write_bytes(b''.join(map(packet,records)))
import hashlib,signal
sequence=list("abcbadaabcdbacdba")
def spawn(mode='ok',cuts=(3,4,12)):
    sink,port=bind()
    p=sp.Popen([folder/'tests','--live-handover',directory,mode,str(port),*map(str,cuts),'--ponymaxthreads=1'],stdout=sp.PIPE,stderr=sp.PIPE,bufsize=0)
    stack.callback(p.wait,5)
    stack.callback(p.kill)
    address=read(p,'listening ')
    return sink,p,address
def capture(sink,left,right,receipt=b'Y'):
    sock=stack.enter_context(sink.accept()[0])
    sock.settimeout(10)
    verify(sock,left,right)
    assert not allbytes(sock)
    sock.sendall(receipt)
    sock.close()
def sender(port):
    proc=sp.Popen([folder/'replay_sender','127.0.0.1',str(port),source,'s','u32-be','--ponymaxthreads=1'],stdout=sp.PIPE,stderr=sp.PIPE)
    stack.callback(proc.wait,5)
    stack.callback(proc.kill)
    return proc
def data(i,body):
    if len(body)>255:return packet(bytes([148,1,2,i,197])+struct.pack(">H",len(body))+body)
    return packet(bytes([148,1,2,i,196,len(body)])+body)
def end(i):
    return packet(bytes([147,1,3,i]))
def ack(i):
    return bytes([147,1,5,i])
def wire(port,start=0):
    s=connect(port)
    assert receive(s)==bytes([148,1,1,start,196,1,115])
    return s
def children(p):
    return [int(k) for f in Path('/proc',str(p.pid),'task').glob('*/children') for k in f.read_text().split()]
import ranges as disk
lengths={}
def init(keys,schedule=(3,4,12),prefix=0):
    global directory,source,cuts
    cuts=schedule
    disk.tmp=root
    disk.fixture(keys,schedule)
    directory=disk.directory
    source=disk.src
    lengths.clear()
    fixture(keys)
    disk.run(0,prefix,'init')
    disk.validate(prefix,epoch(prefix))
def epoch(pos):
    return (pos>=cuts[0])+(pos>=cuts[2])
def ends(start,n):
    g,e,h=cuts
    while start<n:
        start=min(start+e,n,*[p for p in (g,h) if p>start])
        yield start
def see(sink,p,left,right,receipt=b'Y'):
    if sink not in select.select([sink,p.stderr],[],[],8)[0]:
        raise RuntimeError(right,p.poll(),p.communicate(timeout=2))
    capture(sink,left,right,receipt)
def done(proc,code=0):
    o,e=proc.communicate(timeout=10)
    assert proc.returncode==code and (code or not e),(proc.returncode,o,e)
    return o.decode().splitlines()
def checklog(lines,start,n):
    assert lines[-1]==f'complete {n}',lines
    assert [int(x.split()[1]) for x in lines if x.startswith('saved ')]==list(ends(start,n)),lines
    expected_reads=2+(epoch(start)!=1)+(start<cuts[2]<=n)
    assert lines[-2]==f'reads {expected_reads}',lines
    pipes=[x.split()[1:] for x in lines if x.startswith('pipe ')]
    expected=[]
    left=start
    for right in ends(start,n):
        if epoch(left)==1:
            remote=[i for i in range(left,right) if disk.remote(records[i][8:])]
            request=59+sum(12+len(records[i]) for i in remote)
            reply=111+sum(12+lengths[i] for i in remote)
            expected.append(list(map(str,[right,request,59,reply])))
        left=right
    assert pipes==expected,(lines,expected)
    assert sum(x.startswith('retired ') for x in lines)==int(start<cuts[2] and n>=cuts[0]),lines
    disk.validate(n,epoch(n))
    return pipes
def play(start,n):
    sink,p,port=spawn(cuts=cuts)
    s=sender(port)
    left=start
    for right in ends(start,n):
        see(sink,p,left,right)
        left=right
    lines=done(p)
    assert not done(s)
    print('replay',start,n,lines)
    return checklog(lines,start,n)
def test(n,start=0):
    init(sequence[:n],prefix=start)
    play(start,n)
def quiet(sink,s):
    try:assert not s.recv(1)
    except ConnectionResetError:pass
    assert not select.select([sink],[],[],0)[0]
def case(fn,*args):
    global root,stack
    with tempfile.TemporaryDirectory() as path,contextlib.ExitStack() as stack:
        root=Path(path)
        fn(*args)
for n in (17,0,1,2,3,4,5,7,8,9,11,12,13,16):case(test,n)
for start in (2,3,7,11,12,15,17):
    case(test,start,start)
    case(test,17,start)
def direct(n,cut=None):
    init(sequence[:n])
    sink,p,port=spawn(cuts=cuts)
    s=wire(port)
    assert not children(p)
    packets=[data(i+1,x) for i,x in enumerate(records)]+[end(n)]
    if cut is not None:
        s.sendall(b''.join(packets[:3])+b''.join(packets[3:])[:cut])
    start=0
    ids=[]
    for pos in ends(0,n):
        if cut is None:s.sendall(b''.join(packets[start:pos]))
        if cut is None and pos==17:
            s.sendall(end(n))
        see(sink,p,start,pos)
        assert receive(s)==ack(pos)
        disk.validate(pos,epoch(pos))
        if epoch(pos)==1:
            actual=children(p)
            assert len(actual)==1 and (not ids or ids==actual)
            ids=actual
        else:assert not children(p)
        if pos==3 and cut is not None:
            s.sendall(b''.join(packets[3:])[cut:])
            s.shutdown(socket.SHUT_WR)
        start=pos
    if cut is None:
        if n!=17:s.sendall(end(n))
        s.shutdown(socket.SHUT_WR)
    quiet(sink,s)
    lines=done(p)
    print('wire',n,cut,lines)
    checklog(lines,0,n)
for n,cut in [(17,None),(17,2),(17,8),(3,None),(12,None)]:case(direct,n,cut)
def fault(mode,captured=7,acked=7,published=7,epoch_at=1,rc=2):
    init(sequence)
    sink,p,port=spawn(mode,cuts)
    s=wire(port)
    s.sendall(b''.join(data(i+1,x) for i,x in enumerate(records))+end(len(records)))
    start=0
    for pos in ends(0,len(records)):
        if pos>captured:break
        see(sink,p,start,pos,b'N' if mode=='refuse' and pos==11 else b'Y')
        if pos<=acked:assert receive(s)==ack(pos)
        start=pos
    if mode in ('session','epoch','attempt','nested','wrong-start','stale-second','missing','duplicate','suffix','outside'):
        ready=select.select([s,sink,p.stderr],[],[],6)[0]
        assert ready and sink not in ready,('invalid response reached capture',mode)
    lines=done(p,rc)
    quiet(sink,s)
    images=disk.validate(published,epoch_at)
    if rc==-9:assert (directory/('at-'+mode)).is_dir()
    print('fault',mode,lines,published,epoch_at)
    original=source.read_bytes()
    source.write_bytes(original[:sum(4+len(x) for x in records[:published])])
    play(published,published)
    assert images==disk.validate(published,epoch(published))
    source.write_bytes(original)
    play(published,len(records))
for mode in ['wrong-start','stale-second','session','epoch','attempt','missing','duplicate','nested','suffix','kill-second','kill-image']:
    case(fault,mode)
case(fault,'kill-load',3,0,3,0)
case(fault,'bad-ready',3,0,3,0)
case(fault,'outside',3,3,3,1)
case(fault,'bad-exit',12,11,12,1)
case(fault,'refuse',11)
for cut,previous,old in [(3,0,0),(12,11,1)]:
    for which in ('data','layout'):
        for point in ('before','renamed','synced'):
            pos=previous if which=='data' and point=='before' else cut
            layout=old+int(which=='layout' and point!='before')
            case(fault,f'{point}-{which}-{cut}',cut,previous,pos,layout,-9)
def sparse(n):
    seed=['a','b']+[str(i) for i in range(n-2)]
    init(seed+list('a'*64+'b'*64),(n,64,n+129),n)
    idle,active=play(n,n+128)
    overhead=int(active[3])-sum(lengths[i] for i in range(n+64,n+128))
    return idle[1:],active[1:3],overhead
def cold_test():
    assert sparse(2)==sparse(4096)
    print('constant pipe overhead at 2 and 4096 keys')
case(cold_test)
def full():
    init([str(i) for i in range(4096)]+['0']*64+['4096'],(4096,64,4200),4096)
    sink,p,port=spawn('dispatch',cuts)
    s=sender(port)
    see(sink,p,4096,4160)
    lines=done(p,2)
    s.communicate(timeout=8)
    assert s.returncode==1
    assert not select.select([sink],[],[],0)[0]
    assert [x for x in lines if x.startswith('saved ')]==['saved 4160']
    assert [x for x in lines if x.startswith('dispatch ')]==['dispatch 4160'],lines
    disk.validate(4160,1)
    print('capacity across restore',lines)
case(full)
def invalid(bad):
    init(sequence)
    saved=disk.current.read_bytes()
    sink,p,port=spawn()
    s=wire(port)
    s.sendall(bad)
    done(p,2)
    quiet(sink,s)
    assert disk.current.read_bytes()==saved
for bad in (data(2,b'12345678b'),data(1,b'12345678'),data(1,b'0'*265),end(1),end(0)+b'x',packet(b'\x93\x01\x04\x01'),packet(b'bad')):
    case(invalid,bad)
def overflow():
    maximum=2**64-1
    start=maximum-2
    init(['a','a','a'],(start+1,4,maximum),1)
    images=disk.validate(1,0)
    m=bytearray(disk.current.read_bytes()[:-32])
    m[61:69]=struct.pack('>Q',start)
    for side,(name,raw) in enumerate(images):
        image=bytearray(raw)
        image[53:61]=struct.pack('>Q',start)
        if not side:
            assert image[-33:]==struct.pack('>QQQQc',0,0,0,1,b'a')
            image[-33:-1]=struct.pack('>QQQQ',*range(start-3,start+1))
        (directory/(name[:-3]+f'{start}-{side}')).write_bytes(image)
        m[86+side*32:118+side*32]=disk.sha(image)
    disk.current.write_bytes(m+disk.sha(m))
    sink,p,port=spawn(cuts=cuts)
    s=connect(port)
    def u64(n):return b'\xcf'+struct.pack('>Q',n)
    assert receive(s)==b'\x94\x01\x01'+u64(start)+b'\xc4\x01s'
    for i in (1,2):
        pos=start+i
        expect[i]['value']=list(range(pos-3,pos+1))
        s.sendall(packet(b'\x94\x01\x02'+u64(pos)+b'\xc4\x09'+struct.pack('>Qc',pos,b'a')))
        see(sink,p,i,i+1)
        assert receive(s)==b'\x93\x01\x05'+u64(pos)
    s.sendall(data(0,records[0]))
    done(p,2)
    quiet(sink,s)
    assert disk.current.read_bytes()[61:70]==struct.pack('>QB',maximum,2)
    sink,p,port=spawn(cuts=cuts)
    s=connect(port)
    assert receive(s)==b'\x94\x01\x01'+u64(maximum)+b'\xc4\x01s'
    s.sendall(packet(b'\x93\x01\x03'+u64(maximum)))
    s.shutdown(socket.SHUT_WR)
    quiet(sink,s)
    done(p)
    print('U64 overflow and restart')
case(overflow)
def orphan():
    init(sequence)
    sink,p,port=spawn()
    s=wire(port)
    s.sendall(b''.join(data(i+1,x) for i,x in enumerate(records[:3])))
    see(sink,p,0,3)
    assert receive(s)==ack(3)
    pid,=children(p)
    status=Path('/proc',str(pid),'status')
    def state():
        try:return status.read_text().split('State:')[1].strip()[0]
        except FileNotFoundError:return 'X'
    os.kill(pid,signal.SIGSTOP)
    try:
        for _ in range(100):
            if state()=='T':break
            time.sleep(.01)
        assert state()=='T'
        p.kill()
        done(p,-9)
        quiet(sink,s)
        before=disk.current.read_bytes()
        disk.run(3)
        assert state()=='T' and disk.current.read_bytes()==before
    finally:
        if state()=='T':os.kill(pid,signal.SIGCONT)
    for _ in range(500):
        if state() in 'ZX':break
        time.sleep(.01)
    assert state() in 'ZX' and disk.current.read_bytes()==before
    print('lock released and peer exited')
    play(3,17)
case(orphan)
def incomplete():
    init(sequence)
    previous=disk.current.read_bytes()
    sink,p,port=spawn()
    s=wire(port)
    s.sendall(data(1,records[0]))
    s.shutdown(socket.SHUT_WR)
    done(p,2)
    quiet(sink,s)
    assert disk.current.read_bytes()==previous
    print('partial without end refused')
case(incomplete)
def peer_check():
    init(sequence,prefix=3)
    saved=disk.current.read_bytes()
    session=b'W'*16
    for failure in ('ok','session','cursor','placement'):
        args=[folder/'tests','--range-peer',directory,'ok',session.hex(),disk.sha(saved).hex(),'3','4','12','--ponymaxthreads=1']
        identity=b'Z'*16 if failure=='session' else session
        first=4 if failure=='cursor' else 3
        body=struct.pack('>Q',1 if failure=='placement' else 2)+(b'a' if failure=='placement' else b'b')
        work=b'\x01\x01'+identity+b'\x01'+os.urandom(16)+struct.pack('>QQIQ',first,first+1,1,first+1)+packet(body)
        p=sp.Popen(args,stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE,bufsize=0)
        stack.callback(p.wait,5)
        stack.callback(p.kill)
        def read_exact(n):
            data=b''
            while len(data)<n:
                assert select.select([p.stdout],[],[],8)[0]
                part=p.stdout.read(n-len(data))
                assert part
                data+=part
            return data
        def message():return read_exact(struct.unpack('>I',read_exact(4))[0])
        ready=message()
        assert ready[:20]==b'\x01\x00'+session+b'\x01\x01'
        p.stdin.write(packet(work))
        if failure=='ok':
            assert message()[:2]==b'\x01\x02'
            assert message()[:2]==b'\x01\x03'
            assert p.communicate(timeout=8)==(b'',b'') and p.returncode==0
        else:
            if failure!='placement':
                assert select.select([p.stdout],[],[],8)[0]
                assert not p.stdout.read(1),('invalid WORK accepted',failure)
            assert p.wait(8)==2
            data=p.stdout.read()
            if failure=='placement':
                assert len(data)==59 and data[4:6]==b'\x01\x02'
            else:assert not data
        assert disk.current.read_bytes()==saved
        print('peer command',failure)
case(peer_check)
print('live checks passed')
