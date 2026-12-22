const {test}=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),path=require('node:path'),os=require('node:os');
const {assembleHunter}=require('./assemble.cjs');
const {inspect,createManifest,prepare,promote}=require('./release.cjs');
const bytes=Buffer.from(assembleHunter()),commit='a'.repeat(40),publishedAt='2026-10-18T12:00:00.000Z';

test('public build is reproducible and uses only repository inputs',()=>{
  const read=fs.readFileSync;
  try {
    fs.readFileSync=function(file,...rest){assert.ok(path.resolve(file).startsWith(path.resolve(__dirname,'..')+path.sep),'External build input: '+file);return read.call(this,file,...rest);};
    assert.equal(assembleHunter(),bytes.toString()); assert.equal(assembleHunter(),bytes.toString());
  } finally {fs.readFileSync=read;}
  assert.deepEqual(fs.readFileSync(path.join(__dirname,'dist/Hunter.js')),bytes,'Committed artifact matches sources');
});

test('release rejects private, truncated, malformed, uncompiled or ambiguous artifacts',()=>{
  assert.equal(inspect(bytes).size,bytes.length);
  for(const code of [bytes.toString().slice(0,-30),bytes.toString().replace('const BUNDLED_COOKIES_LEO = [];','const BUNDLED_COOKIES_LEO = ["synthetic"];'),
    bytes.toString().replace('await main();','invalid syntax $$$\nawait main();')]) assert.throws(()=>inspect(Buffer.from(code)));
  for(const patch of [{channel:'other'},{commit:'main'},{publishedAt:'yesterday'}]) assert.throws(()=>createManifest({bytes,commit,channel:'beta',publishedAt,...patch}));
});

test('beta leaves legacy stable untouched and promotion uses exactly the beta bytes without build',()=>{
  const root=fs.mkdtempSync(path.join(os.tmpdir(),'hunter-release-'));
  try {
    fs.mkdirSync(path.join(root,'stories-hunter/dist'),{recursive:true});fs.writeFileSync(path.join(root,'stories-hunter/dist/Hunter.js'),bytes);
    const legacy=path.join(root,'scriptable_uol_stories_hunter.js');fs.writeFileSync(legacy,'old-stable');
    const read=sha=>{assert.equal(sha,commit);return bytes;};
    const beta=prepare({root,read,commit,publishedAt});assert.equal(fs.readFileSync(legacy,'utf8'),'old-stable');
    // Working tree can change: promotion uses the immutable committed candidate.
    fs.writeFileSync(path.join(root,'stories-hunter/dist/Hunter.js'),'different-working-copy');
    const stable=promote({root,read,publishedAt});assert.equal(stable.sha256,beta.sha256);assert.equal(stable.artifact,beta.artifact);
    assert.deepEqual(fs.readFileSync(legacy),bytes);
    assert.throws(()=>prepare({root,read,commit,publishedAt}),/differs/);
    assert.throws(()=>promote({root,read:()=>Buffer.from('bad'),publishedAt}));
  } finally {fs.rmSync(root,{recursive:true,force:true});}
});

test('public repository publication writes the same manifest with its own artifact and verifies integrity',()=>{
  const {writePublic,publishPublic,verifyPublicManifest}=require('./release.cjs');
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'hunter-public-'));
  try {
    for(const channel of ['stable','beta']){
      const manifest=createManifest({bytes,commit,channel,publishedAt});
      const published=writePublic({dir,manifest,bytes});
      const file=channel==='beta'?'dist/Hunter-beta.js':'dist/Hunter.js';
      assert.equal(published.artifact,'https://raw.githubusercontent.com/leosaquetto/uol-hunter-releases/main/'+file);
      assert.deepEqual({...published,artifact:manifest.artifact},manifest);
      assert.deepEqual(fs.readFileSync(path.join(dir,file)),bytes);
      assert.deepEqual(JSON.parse(fs.readFileSync(path.join(dir,'releases',channel+'.json'),'utf8')),published);
    }
    const manifest=writePublic({dir,manifest:createManifest({bytes,commit,channel:'stable',publishedAt}),bytes});
    assert.throws(()=>verifyPublicManifest({...manifest,sha256:'0'.repeat(64)},bytes),/integrity/);
    assert.throws(()=>verifyPublicManifest({...manifest,artifact:manifest.artifact.replace('uol-hunter-releases','x')},bytes),/URL/);
    assert.throws(()=>writePublic({dir,manifest:createManifest({bytes,commit,channel:'stable',publishedAt}),bytes:Buffer.from('bad')}));
  } finally {fs.rmSync(dir,{recursive:true,force:true});}
});

test('publish-public pushes through local git and checks the remote bytes; nothing to commit is a no-op',()=>{
  const {publishPublic,prepare}=require('./release.cjs');
  const root=fs.mkdtempSync(path.join(os.tmpdir(),'hunter-pub-root-'));
  try {
    fs.mkdirSync(path.join(root,'stories-hunter/dist'),{recursive:true});fs.writeFileSync(path.join(root,'stories-hunter/dist/Hunter.js'),bytes);
    prepare({root,read:()=>bytes,commit,publishedAt,channel:'stable'});
    const calls=[];let dirty=true,pushed;
    const run=(cmd,args,opts={})=>{calls.push([cmd,...args]);
      if(cmd==='git'&&args[0]==='status')return dirty?' M x':'';
      if(cmd==='git'&&args[0]==='push')pushed=true;
      return '';};
    const fetchRaw=url=>url.endsWith('.json')?fs.readFileSync(path.join(root,'stories-hunter/releases/stable.json')).toString().replace(/"artifact": "[^"]+"/,'"artifact": "https://raw.githubusercontent.com/leosaquetto/uol-hunter-releases/main/dist/Hunter.js"'):bytes;
    const result=publishPublic({channel:'stable',root,run,fetchRaw});
    assert.equal(result.published,true);assert.ok(pushed);
    assert.deepEqual(calls[0].slice(0,4),['git','clone','--depth','1']);
    dirty=false;pushed=false;
    assert.equal(publishPublic({channel:'stable',root,run,fetchRaw}).published,false);assert.ok(!pushed);
    dirty=true;
    assert.throws(()=>publishPublic({channel:'stable',root,run,fetchRaw:url=>url.endsWith('.json')?fetchRaw(url):Buffer.from('tampered')}));
  } finally {fs.rmSync(root,{recursive:true,force:true});}
});
