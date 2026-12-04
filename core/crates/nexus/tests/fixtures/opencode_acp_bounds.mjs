import assert from "node:assert/strict";
import {pathToFileURL} from "node:url";
const [plugin,mode] = process.argv.slice(2);
Object.assign(process.env,{NEXUS_OPENCODE_BRIDGE_URL:"http://bridge",NEXUS_OPENCODE_BRIDGE_TOKEN:"fixture",
  NEXUS_OPENCODE_SERVER_URL:"http://native",OPENCODE_SERVER_PASSWORD:"fixture",NEXUS_NAME:"fixture",
  NEXUS_OPENCODE_SESSION_ID:"ses_root",NEXUS_OPENCODE_PROMPT_MODEL:"fixture/model"});
const limit=128*1024;
const binding={sessionID:"ses_root",messageID:"msg_fixture"};
const parts=[{type:"text",text:"🦀\n\""}];
const body={messageID:binding.messageID,agent:"build",parts,model:{providerID:"fixture",modelID:"model"}};
parts[0].text += "x".repeat(limit-Buffer.byteLength(JSON.stringify(body))+(mode==="request-over"?1:0));
const result={info:{id:"msg_assistant",role:"assistant",sessionID:"ses_root",parentID:binding.messageID,time:{completed:123},finish:"stop"},parts:[],opaque:""};
result.opaque="x".repeat(limit-Buffer.byteLength(JSON.stringify(result))+(mode==="response-over"?1:0));
const raw=JSON.stringify(result);
let effects=0, polls=0, hooks;
const empty=()=>new Response(null,{status:204});
globalThis.fetch=async(input,init={})=>{
  const url=String(input);
  if(url.endsWith("/turn/next")) {
    if(++polls===1) return Response.json({id:"one",text:"",acp:{...binding,parts,timeoutMs:1000}});
    return new Promise(()=>{});
  }
  if(url.endsWith("/config")) return Response.json({default_agent:"build"});
  if(url.endsWith("/bind")) {
    assert.deepEqual(JSON.parse(init.body),binding);
    if(mode==="deferred-ready") {
      await hooks.event({event:{type:"session.status",properties:{sessionID:"ses_root",status:{type:"busy"}}}});
      setTimeout(()=>void hooks.event({event:{type:"session.idle",properties:{sessionID:"ses_root"}}}),10);
    }
    return empty();
  }
  if(url.endsWith("/message")) {
    effects++;
    assert.equal(Buffer.byteLength(init.body),limit,"actual native encoding includes Unicode/escapes/agent/model");
    return new Response(raw);
  }
  if(url.endsWith("/acp-result")) {
    assert.ok(mode==="exact"||mode==="deferred-ready");assert.equal(effects,1);
    assert.equal(JSON.parse(init.body).rawHttpBody,raw);
    setTimeout(()=>process.exit(0),0);return empty();
  }
  if(url.endsWith("/acp-error")) {
    assert.notEqual(mode,"exact");assert.equal(effects,mode==="request-over"?0:1);
    assert.match(JSON.parse(init.body).error,/128 KiB/);
    setTimeout(()=>process.exit(0),0);return empty();
  }
  throw Error(`unexpected ${url}`);
};
hooks=await(await import(pathToFileURL(plugin).href)).nexus();
setTimeout(()=>{throw Error("bound fixture timed out");},3000);
