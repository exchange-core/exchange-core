# Contributing

Use JDK 25 and Maven 3.6.3 or newer. Before opening a pull request against `master`, run the same checks as CI:

```sh
mvn verify
mvn -Pit test
```

The first command builds the library and runs unit tests and Cucumber scenarios. The second runs the integration suite,
including the trading example and journal recovery. See [Testing](README.md#testing) for stress tests and benchmarks.

In the PR, describe the behavior change and the checks you ran. For bugs, include a small reproducer or a regression test.
For performance changes, include before-and-after results and the command, JDK, and hardware used to measure them.

## Releasing to Maven Central

Run the checks above with JDK 25. Build from a release commit with a version that does not end in
`-SNAPSHOT`. Configure GnuPG with the release signing key and make its public key available as described in the
[Central signing requirements](https://central.sonatype.org/publish/requirements/gpg/).

To build a signed bundle locally without uploading it, run:

```sh
mvn -Pcentral-release -Dcentral.skipUpload=true deploy
```

The bundle is written to `target/central-publishing/central-bundle.zip`.

To upload through Maven, configure a [Central Portal token](https://central.sonatype.org/publish/generate-portal-token/)
under server ID `central` in your Maven `settings.xml` and run:

```sh
mvn -Pcentral-release deploy
```

Review the validated deployment in the [Central Portal](https://central.sonatype.com/publishing/deployments)
and publish it there.
