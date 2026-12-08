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

A release is cut from `master` with the Maven Release Plugin; the `central-release` profile signs the artifacts and
uploads them through the [Central Portal](https://central.sonatype.com/publishing/deployments).

You need JDK 25, GnuPG with the release signing key (its public key published as described in the
[Central signing requirements](https://central.sonatype.org/publish/requirements/gpg/)), and in `~/.m2/settings.xml`:

- a [Central Portal token](https://central.sonatype.org/publish/generate-portal-token/) under server ID `central`;
- the key passphrase as the `gpg.passphrase` property of an active profile. The build hands it to `gpg` in loopback
  mode, so no passphrase prompt appears.

Steps:

1. Run the checks above. Put the release date into [RELEASE_NOTES.md](RELEASE_NOTES.md) and the new version into the
   README installation snippet.
2. Optionally, build a signed bundle without uploading it. The bundle is written to
   `target/central-publishing/central-bundle.zip`.

   ```sh
   mvn -Pcentral-release -Dcentral.skipUpload=true -DskipTests deploy
   ```

3. Prepare the release: it sets the release version, builds and tests it (`mvn clean verify`, which deletes `target/`),
   commits, tags `exchange-core-<version>` and commits the next snapshot version. Nothing is pushed.

   ```sh
   mvn release:prepare -DreleaseVersion=0.6.0 -DdevelopmentVersion=0.7.0-SNAPSHOT
   ```

   In PowerShell, write `mvn --% release:prepare ...`: without the stop-parsing token PowerShell may split
   `-DreleaseVersion=0.6.0` at the dots. Check the versions and the tag name that `release:prepare` shows.

4. Perform the release: it builds the tag in `target/checkout` with the `central-release` profile, signs, uploads and
   waits until Maven Central has published the deployment. **This step cannot be undone**: a published version can
   never be replaced.

   ```sh
   mvn release:perform
   ```

5. Push the release commits and the tag, then delete `target/checkout` (its git files are read-only, so a later
   `mvn clean` fails on them).

   ```sh
   git push origin master exchange-core-0.6.0
   ```

6. Create a GitHub Release for the tag from the release notes.
