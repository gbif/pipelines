package org.gbif.pipelines.common.configs;

import com.beust.jcommander.Parameter;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
public class ChecklistBankConfiguration {

  @Parameter(names = "--clb-api-url")
  public String url;

  @Parameter(names = "--clb-api-user")
  public String user;

  @Parameter(names = "--clb-api-password")
  public String password;

  @Parameter(names = "--clb-callback-url")
  public String callbackUrl;

  /**
   * Signs the callback URLs, must match validation.clbCallback.secret of validator-ws and
   * clb.callback.secret of flow-orchestrator-ws.
   */
  @Parameter(names = "--clb-callback-secret")
  public String callbackSecret;

  /**
   * ChecklistBank's callback for validations dispatched by the flow-orchestrator, for example
   * {@code https://flow-orchestrator-ws.<domain>/validation/clbValidationCallback}. Signed with
   * {@code --clb-callback-secret} like the legacy URL, so flow-orchestrator-ws needs the same
   * secret ({@code clb.callback.secret}). If unset, those validations use {@code
   * --clb-callback-url} as well.
   */
  @Parameter(names = "--orchestrator-clb-callback-url")
  public String orchestratorCallbackUrl;

  public ChecklistBankConfiguration(String url, String user, String password, String callbackUrl) {
    this(url, user, password, callbackUrl, null, null);
  }

  public ChecklistBankConfiguration(
      String url, String user, String password, String callbackUrl, String callbackSecret) {
    this(url, user, password, callbackUrl, callbackSecret, null);
  }
}
