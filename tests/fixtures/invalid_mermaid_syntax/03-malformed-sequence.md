# Invalid Sequence Diagram: Unclosed alt Block

```mermaid
sequenceDiagram
    participant A
    participant B
    A->>B: Hello
    alt Broken block without end
        B-->>A: Reply
```
