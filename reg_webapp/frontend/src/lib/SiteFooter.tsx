import { ReportProblem } from "./ReportProblem";
import styles from "./SiteFooter.module.css";

/** regkit.se's footer, under every page (`REGKIT_SITE` builds only): "Report
 * a problem" on a page without the row at its foot (the start page), the
 * work-in-progress notice, the maintainer line, the licence, source and
 * privacy links. */
export function SiteFooter({
  reportVersion,
}: {
  /** The catalog version a report names; `null` where the server takes none
   * or the page has its own row. */
  reportVersion: string | null;
}) {
  return (
    <footer className={styles.footer}>
      <div className={styles.inner}>
        {reportVersion !== null && (
          <div className={styles.report}>
            <ReportProblem catalogVersion={reportVersion} at="footer" />
          </div>
        )}
        <p>
          Work in progress: expect breaking changes. Projects are written in R
          for now; browsing the catalog needs no R.
        </p>
        <p>
          Maintained by Adam Altmejd. An independent project, not affiliated
          with SCB or any other data provider.
        </p>
        <p>
          Register Research Toolkit. MIT license.{" "}
          <a href="https://github.com/adamaltmejd/registry-research-toolkit">
            Source and issues on GitHub
          </a>
          .{" "}
          <a href="https://github.com/adamaltmejd/registry-research-toolkit/blob/main/plugins/regkit/PRIVACY.md">
            Privacy
          </a>
          .
        </p>
      </div>
    </footer>
  );
}
