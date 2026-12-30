import fcntl,hashlib,itertools,signal,struct,subprocess as sp,sys,tempfile
from collections import Counter
from pathlib import Path
exe=Path('build')/sys.argv[1]/'tests'
sequence=list('abcbadaacacbadcba')
def packet(x):return struct.pack('>I',len(x))+x
def fixture(keys=sequence,schedule=(3,4,12)):
    global directory,src,current,stream,cuts
    cuts=schedule
    stream=keys
    directory=Path(tmp)/str(next(ids))
    directory.mkdir(mode=0o700)
    (directory/'ranges.lock').touch(mode=0o600)
    src=directory.with_suffix('.input')
    current=directory/'ranges.current'
    counts=Counter()
    with src.open('wb') as out:
        for k in keys:
            counts[k]+=1
            out.write(packet(struct.pack('>Q',counts[k])+k.encode()))
def run(start=0,count=0,mode='ok',rc=0,schedule=None):
    args=[exe,'--ranges',directory,mode,src,str(start),str(count),*map(str,schedule or cuts),'--ponymaxthreads=1']
    p=sp.run(args,timeout=15,capture_output=True)
    assert p.returncode==rc,(args,p.returncode,p.stdout,p.stderr)
    if rc<0:assert (directory/('at-'+mode)).is_dir()
    elif rc==2:assert p.stderr==b'failed ranges\n'
    else:assert not p.stderr and p.stdout.splitlines()[-1].startswith(b'final ')
    return p.stdout.decode().splitlines()
def sha(x):return hashlib.sha256(x).digest()
def remote(k):return int.from_bytes(hashlib.md5(k).digest(),'big')>=(2**128-1)//2
ids=itertools.count()
def validate(pos,epoch):
    m=current.read_bytes()
    assert len(m)==182 and m[:5]==b'FZRM\x01' and sha(m[:-32])==m[-32:]
    assert struct.unpack_from('>QQQQB',m,37)==(*cuts,pos,epoch)
    attempt=m[70:86]
    assert any(attempt)
    seen={}
    images=[]
    for side in (0,1):
        name='range-%s-%d-%d'%(attempt.hex(),pos,side)
        image=(directory/name).read_bytes()
        images.append((name,image))
        assert sha(image)==m[86+32*side:118+32*side]
        assert image[:62]==b'FZRI\x01'+m[5:37]+attempt+struct.pack('>QB',pos,side)
        n,=struct.unpack_from('>I',image,62)
        offset=66
        for _ in range(n):
            size,=struct.unpack_from('>I',image,offset)
            key=image[offset+4:offset+4+size]
            offset+=4+size
            assert 1<=size<=256 and remote(key)==side
            length,=struct.unpack_from('>I',image,offset)
            assert length==32+size and image[offset+36:offset+4+length]==key
            assert key.decode() not in seen
            seen[key.decode()]=struct.unpack_from('>QQQQ',image,offset+4)
            offset+=length+4
        assert offset==len(image)
    assert seen=={key:tuple(max(0,i) for i in range(n-3,n+1)) for key,n in Counter(stream[:pos]).items()}
    return images
def check_crash(cut,stage,at):
    fixture()
    start,old=(0,0) if cut==3 else (11,1)
    run(0,start,'init')
    prev=validate(start,old)
    mode=f'{at}-{stage}-{cut}'
    run(start,cut-start,mode,-signal.SIGKILL)
    position=start if at=='before' and stage=='data' else cut
    epoch=old+int(stage=='layout' and at!='before')
    for name,image in prev:assert (directory/name).read_bytes()==image
    saved=validate(position,epoch)
    switch=position==cut and epoch==old
    log=run(position)
    assert log[:3]==[f'load 0 {position}',f'load 1 {position}',f'restored {position} {epoch}'],log
    assert len(log)==4+int(switch)
    assert saved==validate(position,epoch+switch)
    stable=current.read_bytes()
    assert len(run(position))==4 and current.read_bytes()==stable
    run(position,len(stream)-position)
    validate(len(stream),2)
    print('recovered',mode,position,epoch)
def test():
    fixture()
    for limit,schedule in [(32768,(4096,4096,8192)),(64,(3,1,12))]:
        fixture(['a']*(limit+1),schedule)
        run(0,limit+1,'init',2)
        assert not current.exists()
        run(0,limit,'init')
        validate(limit,2)
        run(limit)
    print('frame and interval limits')
    fixture()
    run(rc=2)
    log=run(0,17,'init')
    assert [x for x in log if x.startswith('load')]==['load 1 3','load 1 12'],log
    assert [x for x in log if x.startswith('data')]==['data 0 0','data 3 0','data 7 1','data 11 1','data 12 1','data 16 2','data 17 2']
    validate(17,2)
    print('uninterrupted',log)
    for key in ('a','b','é','x'*256):
        fixture([key]*17)
        run(mode='init')
        for i,j,epoch in [(0,3,1),(3,7,1),(7,11,1),(11,12,2),(12,17,2)]:
            run(i,j-i)
            validate(j,epoch)
            assert run(j)[-1]==f'final {j} {epoch}'
    print('empty ranges and idle restarts')
    for args in itertools.product((3,12),('data','layout'),('before','renamed','synced')):
        check_crash(*args)
    fixture()
    run(0,3,'init')
    originals=validate(3,1)
    m=current.read_bytes()
    run(mode='init',rc=2)
    run(2,rc=2)
    run(3,rc=2,schedule=(3,5,12))
    with (directory/'ranges.lock').open('r+b') as locked:
        fcntl.flock(locked,fcntl.LOCK_EX|fcntl.LOCK_NB)
        run(3,1,rc=2)
    assert m==current.read_bytes()
    for offset in (0,5,44,52,60,69,70,86,118):
        data=bytearray(m[:-32])
        data[offset]^=4
        bad=data+sha(data)
        current.write_bytes(bad)
        run(3,rc=2)
        assert current.read_bytes()==bad
    for bad in [m[:-1],m+b'!',m[:-1]+bytes([m[-1]^1])]:
        current.write_bytes(bad)
        run(3,rc=2)
    current.write_bytes(m)
    name,original=originals[1]
    f=directory/name
    assert original[66:]==packet(b'b')+packet(struct.pack('>QQQQ',0,0,0,1)+b'b')
    f.unlink()
    run(3,rc=2)
    f.write_bytes(original[:-1])
    run(3,rc=2)
    def entry(key,n,embedded=None):
        return packet(key)+packet(struct.pack('>QQQQ',0,0,n-1,n)+(embedded or key))
    for label,bad in [
        ('placement',original[:66]+entry(b'a',1)),
        ('embedded',original[:66]+entry(b'b',1,b'd')),
        ('sum',original[:66]+entry(b'b',2)),
        ('gap',original[:66]+packet(b'b')+packet(struct.pack('>QQQQ',0,1,0,1)+b'b')),
        ('suffix',original+b'x'),('side',original[:61]+b'\0'+original[62:]),
        ('attempt',original[:37]+bytes(16)+original[53:])]:
        f.write_bytes(bad)
        body=m[:118]+sha(bad)
        current.write_bytes(body+sha(body))
        print('reject',label)
        run(3,rc=2)
        assert current.read_bytes()==body+sha(body)
    f.write_bytes(original)
    current.write_bytes(m)
    run(3)
    for bad in (b'',packet(b'x'),packet(struct.pack('>Q',3)+b'b')):
        src.write_bytes(src.read_bytes()[:39]+bad)
        run(3,1,rc=2)
        assert current.read_bytes()==m
    name,image=originals[0]
    assert image[:66].endswith(struct.pack('>I',2))
    dup=image[:66]+entry(b'a',1)*2
    (directory/name).write_bytes(dup)
    body=m[:86]+sha(dup)+m[118:-32]
    current.write_bytes(body+sha(body))
    print('reject duplicate')
    run(3,rc=2)
    for at,invalid in [(3,2),(7,0),(17,1)]:
        fixture()
        run(0,at,'init')
        body=bytearray(current.read_bytes()[:-32])
        body[69]=invalid
        current.write_bytes(body+sha(body))
        run(at,rc=2)
        assert current.read_bytes()==body+sha(body)
    for cut,epoch in [(3,0),(12,1)]:
        fixture()
        run(mode='init')
        run(0,cut,'synced-data-'+str(cut),-signal.SIGKILL)
        image,contents=validate(cut,epoch)[1]
        path=directory/image
        saved=current.read_bytes()
        path.write_bytes(contents[:-1])
        run(cut,1,rc=2)
        assert current.read_bytes()==saved
        path.write_bytes(contents)
        lines=run(cut,1)
        assert lines[2:]==[f'restored {cut} {epoch}',f'layout {cut} {epoch+1}',f'data {cut+1} {epoch+1}',f'final {cut+1} {epoch+1}'],lines
        validate(cut+1,epoch+1)
    print('invalid input, restore, epoch, pending damage and lock checks')
    fixture([str(i) for i in range(4096)]+['0']*16+['4096'],(4096,4096,4112))
    run(0,4096,'init')
    validate(4096,1)
    run(4096,16)
    validate(4112,2)
    run(4112,1,rc=2)
    validate(4112,2)
    print('capacity, sparse and full restoration passed')
    images=validate(4112,2)
    m=bytearray(current.read_bytes()[:-32])
    m[61:69]=struct.pack('>Q',4113)
    for side,(name,raw) in enumerate(images):
        image=bytearray(raw)
        image[53:61]=struct.pack('>Q',4113)
        if side==remote(b'4096'):
            count,=struct.unpack_from('>I',raw,62)
            assert count+1<=4096
            image[62:66]=struct.pack('>I',count+1)
            image.extend(entry(b'4096',1))
        (directory/name.replace('-4112-', '-4113-')).write_bytes(image)
        m[86+side*32:118+side*32]=sha(image)
    current.write_bytes(m+sha(m))
    validate(4113,2)
    run(4113,rc=2)
    assert current.read_bytes()==m+sha(m)
    print('aggregate cap on restore')
if __name__=='__main__':
    with tempfile.TemporaryDirectory() as tmp:
        test()
    print('range checks passed')
