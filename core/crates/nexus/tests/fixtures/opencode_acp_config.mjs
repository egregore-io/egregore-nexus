import assert from "node:assert/strict";
import {pathToFileURL} from "node:url";
const [plugin, mode] = process.argv.slice(2);
Object.assign(process.env, {NEXUS_OPENCODE_BRIDGE_URL:"http://bridge",NEXUS_OPENCODE_BRIDGE_TOKEN:"fixture",
  NEXUS_OPENCODE_SERVER_URL:"http://native",OPENCODE_SERVER_PASSWORD:"fixture",NEXUS_NAME:"fixture",NEXUS_OPENCODE_SESSION_ID:"ses_root"});
delete process.env.NEXUS_OPENCODE_PROMPT_MODEL;
delete process.env.NEXUS_OPENCODE_PROMPT_AGENT;
if (mode === "explicit") Object.assign(process.env,{NEXUS_OPENCODE_PROMPT_MODEL:"fixture/launch-model",NEXUS_OPENCODE_PROMPT_AGENT:"launch-agent"});
const limit=128*1024, stats={config:0,providers:0,native:0,legacy:0,errors:0,results:0,cancelled:0,read:0};
let polls=0,hooks,redirectOkay=true;
const empty=()=>new Response(null,{status:204});
const check=(condition,message)=>{if(!condition){process.stderr.write(`${mode}: ${message}; ${JSON.stringify(stats)}\n`);process.exit(1);}};
const object=()=>({default_agent:"configured-agent",model:"fixture/config-model",agent:{"configured-agent":{prompt:"🦀\n\""}}});
const catalog=()=>({providers:[{id:"fixture",models:{"provider-model":{id:"provider-model",name:"🦀\n\""}}}],default:{fixture:"provider-model"}});
function padded(value,field,over=false) {
  const n=Buffer.byteLength(JSON.stringify(value));
  field(value,"x".repeat(limit-n+Number(over)));
  const wire=JSON.stringify(value);
  assert.equal(Buffer.byteLength(wire),limit+Number(over));
  return wire;
}
function stream(wire,declared) {
  const bytes=Buffer.from(wire);let offset=0;
  const body=new ReadableStream({pull(controller){if(offset===bytes.length){controller.close();return;}const end=Math.min(offset+(mode.endsWith("tiny")?1:4096),bytes.length);stats.read+=end-offset;controller.enqueue(bytes.subarray(offset,end));offset=end;}});
  const cancel=body.cancel.bind(body);body.cancel=(...args)=>{stats.cancelled++;return cancel(...args);};
  const getReader=body.getReader.bind(body);body.getReader=(...args)=>{const reader=getReader(...args),cancel=reader.cancel.bind(reader);reader.cancel=(...args)=>{stats.cancelled++;return cancel(...args);};return reader;};
  return new Response(body,{headers:declared===undefined?{}:{"content-length":declared}});
}
const providerMode=mode.startsWith("providers-");
const fail=mode.includes("over")||mode.includes("malformed")||mode.includes("http")||mode==="providers-empty"||mode==="cold-fail-cache";
function done() {
  check(stats.native===(fail||mode==="legacy-then-acp"?0:mode==="cached-acp"?2:mode==="legacy-fallback"?0:1),"wrong ACP native POST count");
  check(redirectOkay,"ACP configuration redirects must be disabled");
  check(stats.legacy===(mode.startsWith("legacy-")?1:0),"legacy lane changed");
  if(mode==="legacy-then-acp")check(stats.config===2&&stats.native===0,"legacy context cannot supply ACP proof");
  if(mode==="cached-acp")check(stats.config===1,"strict ACP cache should be reused");
  if(mode==="cold-fail-cache")check(stats.config===1&&stats.errors===2,"failed strict cache cannot silently retry/fallback");
  if(mode.includes("over")||mode==="legacy-then-acp"||mode==="cold-fail-cache")check(stats.cancelled>0,"oversized body must be cancelled");
  if(mode.includes("header-over"))check(stats.read<=4096+(providerMode?36:0),"oversized header must refuse before consuming the body");
  process.stdout.write(`${mode}: ${JSON.stringify(stats)}\n`);process.exit(0);
}
globalThis.fetch=async(input,init={})=>{
  const url=String(input);
  if(url.endsWith("/turn/next")) {
    const n=++polls;
    const total=["cached-acp","legacy-then-acp","cold-fail-cache"].includes(mode)?2:1;
    if(n>total)return new Promise(()=>{});
    const legacy=mode==="legacy-fallback"||(mode==="legacy-then-acp"&&n===1);
    return Response.json({id:String(n),text:"legacy",...(legacy?{}:{acp:{sessionID:"ses_root",messageID:`msg_owned${n}`,parts:[{type:"text",text:"small ACP"}],timeoutMs:1000}})});
  }
  if(url.endsWith("/config")||url.endsWith("/config/providers")) {
    const providers=url.endsWith("/providers"),which=providers?"providers":"config";
    stats[which]++;
    const legacy=mode==="legacy-fallback"||(mode==="legacy-then-acp"&&stats.config===1);
    if(!legacy)redirectOkay&&=init.redirect==="error";
    if(mode==="legacy-fallback")return new Response("bad",{status:500});
    if(!providers&&mode==="config-malformed-json")return stream("{");
    if(!providers&&mode==="config-malformed-utf8")return stream(Buffer.from([0xff]));
    if(!providers&&mode==="config-malformed-length")return stream(JSON.stringify(object()),"invalid");
    if(providers&&mode==="providers-malformed-json")return stream("{");
    if(providers&&mode==="providers-malformed-prototype")return stream(JSON.stringify({providers:[{id:"toString",models:{model:{id:"model"}}}],default:{}}));
    if((providers&&mode==="providers-http")||(!providers&&mode==="config-http"))return new Response("bad",{status:500});
    if((providers&&mode==="providers-malformed")||(!providers&&mode==="config-malformed"))return stream(JSON.stringify(providers?{providers:"invalid"}:[]));
    if(mode==="providers-empty"&&providers)return stream('{"providers":[],"default":{}}');
    if(!providers&&providerMode)return stream('{"default_agent":"configured-agent"}');
    const value=providers?catalog():object();
    const target=providers?providerMode:!providerMode;
    const over=target&&(mode.includes("over")||mode==="legacy-then-acp"||mode==="cold-fail-cache");
    const wire=target&&(mode.includes("exact")||over)?padded(value,(v,s)=>{if(providers)v.providers[0].models["provider-model"].name+=s;else v.agent["configured-agent"].prompt+=s;},over):JSON.stringify(value);
    return stream(wire,mode.includes("header-over")&&target?String(limit+1):undefined);
  }
  if(url.endsWith("/bind"))return empty();
  if(url.endsWith("/message")) {
    stats.native++;
    check(!fail&&mode!=="legacy-then-acp","refused lookup must make ZERO native POSTs");
    check(init.redirect==="error","native POST redirects must be disabled");
    const body=JSON.parse(init.body);
    check(body.agent===(mode==="explicit"?"launch-agent":"configured-agent"),"native agent changed");
    check(body.model.modelID===(mode==="explicit"?"launch-model":providerMode?"provider-model":"config-model"),"native model changed");
    return Response.json({info:{id:"msg_assistant",role:"assistant",sessionID:"ses_root",parentID:body.messageID,time:{completed:123},finish:"stop"},parts:[]});
  }
  if(url.endsWith("/prompt_async")) {
    stats.legacy++;
    const body=JSON.parse(init.body);
    if(mode==="legacy-fallback")check(body.agent==="build"&&!body.model,"legacy permissive fallback changed");
    setTimeout(async()=>{await hooks.event({event:{type:"message.updated",properties:{info:{id:body.messageID,role:"user",sessionID:"ses_root"}}}});await hooks.event({event:{type:"session.idle",properties:{sessionID:"ses_root"}}});},0);
    return empty();
  }
  if(url.endsWith("/acp-error")) {
    stats.errors++;
    check(fail||mode==="legacy-then-acp","small valid basis must not fail");
    if(mode!=="cold-fail-cache"||stats.errors===2)setTimeout(done,0);
    return empty();
  }
  if(url.endsWith("/acp-result")) {stats.results++;if(mode!=="cached-acp"||stats.results===2)setTimeout(done,0);return empty();}
  if(url.endsWith("/accepted"))return Response.json({canonicalEcho:false});
  if(url.endsWith("/complete")){if(mode==="legacy-fallback")setTimeout(done,0);return empty();}
  if(url.endsWith("/event")||url.endsWith("/model"))return empty();
  throw Error(`unexpected ${url}`);
};
hooks=await(await import(pathToFileURL(plugin).href)).nexus();
setTimeout(()=>{check(false,"fixture timed out");},3000);
