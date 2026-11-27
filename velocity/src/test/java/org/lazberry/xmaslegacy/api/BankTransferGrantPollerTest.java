package org.lazberry.xmaslegacy.api;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class BankTransferGrantPollerTest {
    @Test
    void onlyMapsProductsWithAnImplementedNativeRewardAction() {
        assertEquals(ProductType.STARTER_PACK, BankTransferGrantPoller.supportedProduct("starter_pack"));
        assertNull(BankTransferGrantPoller.supportedProduct("supporter"));
        assertNull(BankTransferGrantPoller.supportedProduct("season_pass"));
        assertNull(BankTransferGrantPoller.supportedProduct("unknown"));
    }
}
