/** The build for regkit.se (`VITE_SITE=regkit`, container-build.yml; vite.config.ts
 * refuses any other value). Its start page is the toolkit's own page, with the
 * regkit logo and the site footer; every other build (a steward's, local dev)
 * has none of them. A build flag, not the deployment details, so the page shows
 * on first paint without waiting for `/api/context`. */
export const REGKIT_SITE: boolean = import.meta.env.VITE_SITE === "regkit";
