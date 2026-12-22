import { describe, expect, it } from "vitest";

import { compileChatMessages } from "./compileChatMessages";

describe("compileChatMessages", () => {
  it("inserts dollar sequences in chat variable values literally", () => {
    const compiled = compileChatMessages(
      [{ role: "user", content: "Price: {{price}}" }],
      {},
      { price: "$$100 $& $` $'" },
    );

    expect(compiled).toEqual([
      { role: "user", content: "Price: $$100 $& $` $'" },
    ]);
  });
});
