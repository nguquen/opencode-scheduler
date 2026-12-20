import { describe, expect, test } from "bun:test"
import { defaultCommandRunner } from "../src/host"

describe("defaultCommandRunner", () => {
  test("latin1 keeps bytes that are not UTF-8, in stdout and in input", () => {
    const bytes = Buffer.from([0x61, 0xff, 0xfe, 0x0a])
    const text = bytes.toString("latin1")
    const out = defaultCommandRunner.run("cat", [], { input: text, encoding: "latin1" })
    expect(Buffer.from(out, "latin1").equals(bytes)).toBe(true)
  })

  test("utf-8 is the default", () => {
    expect(defaultCommandRunner.run("cat", [], { input: "café\n" })).toBe("café\n")
  })
})
