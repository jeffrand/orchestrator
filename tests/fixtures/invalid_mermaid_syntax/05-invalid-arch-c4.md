# Invalid Architecture-Beta and C4Context

```mermaid
architecture-beta
    service s1(server)[Svc1]
    service s2(server)[Svc2]
    s1:X --> Y:s2
```

```mermaid
C4Context
    System_Boundary(b1, "Open Boundary") {
        System(s1, "App")
```
