// Generated from Nexus object declarations. Do not edit.
import { NexusObject, invoke } from './object.mjs';
const methods = new Map([["thread.rename",{"object":"Thread","id":"threadId","method":"rename","wire":"thread.rename","capability":"thread.rename.guarded.v1","result":"void","fields":{"expectedThreadId":"self.id","name":"self.name","newName":"arg.newName"}}]]);

export class Thread extends NexusObject {
  constructor(binding, snapshot) {
    super(binding, snapshot.threadId);
    this.name = snapshot.name;
    Object.freeze(this);
  }
  static renameCapability = methods.get("thread.rename").capability;
  rename(newName) { return invoke(this, methods.get("thread.rename"), { "expectedThreadId": this.id, "name": this.name, "newName": newName }); }
}

export function permits(call, scope) {
  const target = call?.params, values = target?.params;
  const entry = methods.get(target?.method);
  const record = (v, n) => v && typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length === n;
  const text = v => typeof v === 'string' && v.trim() && v.length <= 1024;
  if (!entry || !record(call, 3) || call.mode !== 'query' || call.method !== 'live.command' ||
      !record(target, 3) || !text(target.callId) || !scope.capabilities.includes(entry.capability)) return false;
  const fields = Object.entries(entry.fields);
  if (!record(values, fields.length) || !fields.every(([key]) => text(values[key]))) return false;
  const id = values[fields.find(([, src]) => src === 'self.id')[0]];
  const snapshot = scope.lookup(entry.object, id);
  return snapshot?.[entry.id] === id && fields.every(([key, src]) =>
    src.startsWith('arg.') || values[key] === (src === 'self.id' ? id : snapshot[src.slice(5)]));
}
