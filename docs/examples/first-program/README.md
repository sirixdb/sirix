# First program

Copy this folder. You need JDK 25 and either Maven or nothing else: the folder brings Gradle.

```bash
mvn -q compile exec:exec     # or
./gradlew -q run             # Windows: gradlew.bat -q run
```

| Program | Shows | Start another one with |
|---|---|---|
| [OrderHistory](src/main/java/OrderHistory.java) | JSON: store an order, change it twice, see what changed, the history of the price, both dates | the default |
| [LawHistory](src/main/java/LawHistory.java) | XML: store a law, change one sentence, read what it said before | `-Dexample=LawHistory` (Maven), `-Pexample=LawHistory` (Gradle) |
| [LawInForce](src/main/java/LawInForce.java) | XML: what changed, and both dates | the same with `LawInForce`; needs a version after 1.0.0-beta7 |

The JVM options a program needs are in [`pom.xml`](pom.xml) and
[`build.gradle.kts`](build.gradle.kts), each with its reason.
The steps are explained in [Your first program](../../FIRST_PROGRAM.md).
