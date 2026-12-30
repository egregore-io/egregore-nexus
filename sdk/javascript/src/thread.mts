import { NexusObject, type Answer, type ObjectBinding } from '../src/object.mjs';

export class Thread extends NexusObject {
  static readonly renameCapability = 'thread.rename.guarded.v1';
  static readonly renameMethod = 'thread.rename';
  readonly name: string;
  constructor(binding: ObjectBinding, snapshot: { threadId: string; name: string }) {
    super(binding, snapshot.threadId);
    this.name = snapshot.name;
    Object.freeze(this);
  }
  rename(newName: string): Promise<Answer<void>> {
    return this.call(Thread.renameMethod, { expectedThreadId: this.id, name: this.name, newName }, value => {
      if (value !== null) throw new TypeError('Unexpected rename result');
    }, { capability: Thread.renameCapability });
  }
}
