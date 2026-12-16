import type { StewardConfig } from "./api";
import styles from "./Home.module.css";
import { InlineMarkdown } from "./InlineMarkdown";
import { HOME_PATH } from "./router";

/** The global catalog on regkit.se: the start page is `/catalog` and the static
 * site at `/` says what the toolkit is and lists the steward catalogs. */
const BESIDE_SITE = HOME_PATH !== "/";

export function Home({
  config,
  brand,
}: {
  config: StewardConfig | null;
  /** `null` while the deployment details are missing: the page then has no name. */
  brand: string | null;
}) {
  const presentation = config?.presentation;
  return (
    <article className={styles.home}>
      {brand === null ? (
        <h1 className="visually-hidden">Home</h1>
      ) : (
        <h1 className={styles.title}>{brand}</h1>
      )}
      {presentation?.description && (
        <p className={styles.tagline}>
          <InlineMarkdown text={presentation.description} />
        </p>
      )}
      {brand !== null && !config && BESIDE_SITE && (
        <>
          <p className={styles.tagline}>
            Registers from SCB, Socialstyrelsen and other data holders: their
            variables, value codes and years. Pick variables into a project and
            download its project_data.json.
          </p>
          <p className={styles.links}>
            <a href="/">About the toolkit</a> ·{" "}
            <a href="/stewards">Data stewards</a>
          </p>
        </>
      )}
    </article>
  );
}
