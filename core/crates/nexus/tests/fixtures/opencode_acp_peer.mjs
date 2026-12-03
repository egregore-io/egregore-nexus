import assert from "node:assert/strict";
import {createServer} from "node:http";
import {pathToFileURL} from "node:url";

const [plugin, bridgeUrl, bridgeToken, mode] = process.argv.slice(2);
let hooks, prompts = 0;
const server = createServer(async (request, response) => {
  assert.equal(request.headers.authorization, `Basic ${Buffer.from("opencode:fixture").toString("base64")}`);
  if (request.url === "/config") {
    response.end(JSON.stringify({default_agent:"build"}));
    return;
  }
  if (request.url === "/provider" && request.method === "GET") {
    // Live plugin publishes the native model catalog at startup; an empty catalog publishes nothing.
    response.end(JSON.stringify({all:[],connected:[]}));
    return;
  }
  assert.equal(request.url,"/session/ses_root/message");
  assert.equal(request.method,"POST");
  let wire = "";
  for await (const chunk of request) wire += chunk;
  const body = JSON.parse(wire);
  assert.equal(++prompts,1);
  assert.equal(body.agent,"build");
  assert.deepEqual(body.model,{providerID:"fixture",modelID:"model"});
  assert.deepEqual(body.parts,[{type:"text",text:"α\n"},{type:"text",text:"second"}]);
  assert.equal(Object.hasOwn(body,"tools"),false,"never rewrite native permissions");
  assert.match(body.messageID,/^msg_/);
  // Both acceptance and idle precede the real native response. Neither can
  // finish this turn or start another queue lane.
  await hooks.event({event:{type:"message.updated",properties:{info:{id:body.messageID,sessionID:"ses_root",role:"user"}}}});
  await hooks.event({event:{type:"session.idle",properties:{sessionID:"ses_root"}}});
  await hooks.event({event:{type:"session.error",properties:{sessionID:"ses_root",error:{message:"unrelated event"}}}});
  await new Promise(resolve => setTimeout(resolve,60));
  const info = {id:"msg_assistant",role:"assistant",sessionID:"ses_root",parentID:body.messageID,time:{completed:123},finish:"stop"};
  if (mode === "denied") info.error = {name:"PermissionDenied",data:{message:"native permission denied"}};
  const parts = mode === "denied" ? [] : [
    {id:"prt_text",messageID:info.id,sessionID:"ses_root",type:"text",text:"answer 🦀"},
    {id:"prt_tool",messageID:info.id,sessionID:"ses_root",type:"tool",callID:"call_tool",tool:"read",state:{status:"completed",input:{nullable:null,path:"fixture"},output:"tool output"}},
  ];
  response.setHeader("content-type","application/json");
  response.end(JSON.stringify({info,parts}).replace(/}$/, ',"exactNative":900719925474099312345,"decimal":1.00000000000000001}'));
});
await new Promise(resolve => server.listen(0,"127.0.0.1",resolve));
Object.assign(process.env,{
  NEXUS_OPENCODE_BRIDGE_URL:bridgeUrl,NEXUS_OPENCODE_BRIDGE_TOKEN:bridgeToken,
  NEXUS_OPENCODE_SERVER_URL:`http://127.0.0.1:${server.address().port}`,
  OPENCODE_SERVER_PASSWORD:"fixture",NEXUS_NAME:"fixture",NEXUS_OPENCODE_SESSION_ID:"ses_root",
  NEXUS_OPENCODE_PROMPT_MODEL:"fixture/model",
});
const realFetch = globalThis.fetch;
globalThis.fetch = async (url, init) => {
  const response = await realFetch(url,init);
  if (String(url).endsWith("/acp-result")) {
    assert.equal(response.status,204);
    setTimeout(() => process.exit(0),20);
  }
  return response;
};
hooks = await (await import(pathToFileURL(plugin).href)).nexus();
setTimeout(() => { throw Error("fixture timed out"); },5000).unref();
