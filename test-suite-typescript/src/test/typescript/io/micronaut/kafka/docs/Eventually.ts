/** Waits until a condition holds: records arrive some time after they are sent. */
export async function eventually(condition: () => boolean, seconds = 20): Promise<void> {
    const deadline = Date.now() + seconds * 1000;
    while (!condition()) {
        if (Date.now() > deadline) {
            throw new Error("The records did not arrive in time");
        }
        await new Promise<void>(resolve => setTimeout(resolve, 50));
    }
}
