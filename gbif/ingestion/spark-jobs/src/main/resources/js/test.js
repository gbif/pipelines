/**
 * Test script executed by OccurrenceInterpretationPipeline (interpret type JS_TEST).
 */

const DWC = 'http://rs.tdwg.org/dwc/terms/';

/**
 * Builds a small summary object of a verbatim record, to test converting JS objects to Java.
 *
 * @param {string} verbatimJson the verbatim ExtendedRecord serialised as JSON
 * @returns {{id: ?string, scientificName: ?string, coreTermsCount: number,
 *     hasCoordinates: boolean, terms: string[], location: Object<string, ?string>}}
 */
function describeRecord(verbatimJson) {
  const record = verbatimJson ? JSON.parse(verbatimJson) : {};
  const coreTerms = record.coreTerms || {};
  const term = (name) => {
    const v = coreTerms[DWC + name];
    return v === undefined || v === null || v === '' ? null : v;
  };

  const filledTerms = Object.keys(coreTerms).filter(
    (k) => coreTerms[k] !== null && coreTerms[k] !== ''
  );
  const lat = parseFloat(term('decimalLatitude'));
  const lon = parseFloat(term('decimalLongitude'));

  return {
    id: record.id || null,
    scientificName: term('scientificName'),
    coreTermsCount: filledTerms.length,
    hasCoordinates: !isNaN(lat) && !isNaN(lon),
    // simple names, e.g. "scientificName" instead of the full term URI
    terms: filledTerms.map((t) => t.substring(t.lastIndexOf('/') + 1)).sort(),
    location: {
      country: term('countryCode') || term('country'),
      locality: term('locality'),
    },
  };
}
