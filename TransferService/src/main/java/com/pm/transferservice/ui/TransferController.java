package com.pm.transferservice.ui;

import com.pm.transferservice.model.TransferRestModel;
import com.pm.transferservice.service.TransferService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/transfer")
@Slf4j
@RequiredArgsConstructor
public class TransferController {

    private final TransferService service;

    @PostMapping()
    public boolean transfer(@RequestBody TransferRestModel transferRestModel){
        return service.transfer(transferRestModel);
    }
}
